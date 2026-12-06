#pragma once

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

#include <util/generic/hash.h>
#include <util/generic/strbuf.h>
#include <util/string/builder.h>

namespace NKikimr {

    namespace NPrivate {

        inline void ApplyStoragePoolSettings(const Ydb::Table::StoragePool& settings,
                NKikimrSchemeOp::TStorageSettings* storage)
        {
            storage->SetPreferredPoolKind(settings.media());
            storage->SetAllowOtherKinds(false);
        }

        template <typename TSettings>
        bool ApplyFamilyCompressionSettings(const TSettings& settings,
                NKikimrSchemeOp::TFamilyDescription* family, TStringBuf entity,
                Ydb::StatusIds::StatusCode* code, TString* error)
        {
            switch (settings.compression()) {
                case TSettings::COMPRESSION_UNSPECIFIED:
                    break;
                case TSettings::COMPRESSION_NONE:
                    family->SetColumnCodec(NKikimrSchemeOp::ColumnCodecPlain);
                    family->ClearColumnCodecLevel();
                    break;
                case TSettings::COMPRESSION_LZ4:
                    family->SetColumnCodec(NKikimrSchemeOp::ColumnCodecLZ4);
                    family->ClearColumnCodecLevel();
                    break;
                case TSettings::COMPRESSION_ZSTD:
                    family->SetColumnCodec(NKikimrSchemeOp::ColumnCodecZSTD);
                    break;
                default:
                    *code = Ydb::StatusIds::BAD_REQUEST;
                    *error = TStringBuilder() << "Unsupported compression value "
                        << (ui32)settings.compression() << " in " << entity << " '" << settings.name() << "'";
                    return false;
            }

            if (settings.has_compression_level()) {
                family->SetColumnCodecLevel(settings.compression_level());
            }
            return true;
        }

        template <typename TSettings>
        bool ApplyFamilyCacheModeSettings(const TSettings& settings,
                NKikimrSchemeOp::TFamilyDescription* family, TStringBuf entity,
                Ydb::StatusIds::StatusCode* code, TString* error)
        {
            switch (settings.cache_mode()) {
                case TSettings::CACHE_MODE_UNSPECIFIED:
                    break;
                case TSettings::CACHE_MODE_REGULAR:
                    if (!AppData()->FeatureFlags.GetEnableTableCacheModes()) {
                        *code = Ydb::StatusIds::BAD_REQUEST;
                        *error = "Setting cache_mode is not allowed";
                        return false;
                    }
                    family->SetColumnCacheMode(NKikimrSchemeOp::ColumnCacheModeRegular);
                    break;
                case TSettings::CACHE_MODE_IN_MEMORY:
                    if (!AppData()->FeatureFlags.GetEnableTableCacheModes()) {
                        *code = Ydb::StatusIds::BAD_REQUEST;
                        *error = "Setting cache_mode is not allowed";
                        return false;
                    }
                    family->SetColumnCacheMode(NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
                    break;
                default:
                    *code = Ydb::StatusIds::BAD_REQUEST;
                    *error = TStringBuilder() << "Unsupported cache mode value "
                        << (ui32)settings.cache_mode() << " in " << entity << " '" << settings.name() << "'";
                    return false;
            }
            return true;
        }

    } // namespace NPrivate

    class TColumnFamilyManager {
    public:
        TColumnFamilyManager(NKikimrSchemeOp::TPartitionConfig* partitionConfig)
            : PartitionConfig(partitionConfig)
        { }

        const NKikimrSchemeOp::TFamilyDescription* FindDefaultFamily() const {
            if (DefaultFamilyIndex != size_t(-1)) {
                return &PartitionConfig->GetColumnFamilies(DefaultFamilyIndex);
            }

            for (size_t index = 0; index < PartitionConfig->ColumnFamiliesSize(); ++index) {
                const auto& family = PartitionConfig->GetColumnFamilies(index);
                if (IsDefaultFamily(family)) {
                    return &family;
                }
            }

            return nullptr;
        }

        NKikimrSchemeOp::TFamilyDescription* MutableDefaultFamily() {
            Modified = true;

            if (DefaultFamilyIndex != size_t(-1)) {
                return PartitionConfig->MutableColumnFamilies(DefaultFamilyIndex);
            }

            for (size_t index = 0; index < PartitionConfig->ColumnFamiliesSize(); ++index) {
                const auto& family = PartitionConfig->GetColumnFamilies(index);
                if (IsDefaultFamily(family)) {
                    DefaultFamilyIndex = index;
                    return PartitionConfig->MutableColumnFamilies(index);
                }
            }

            DefaultFamilyIndex = PartitionConfig->ColumnFamiliesSize();
            auto* family = PartitionConfig->AddColumnFamilies();
            family->SetId(0);
            return family;
        }

        NKikimrSchemeOp::TFamilyDescription* MutableNamedFamily(const TString& name) {
            Modified = true;

            if (name == "default") {
                return MutableDefaultFamily();
            }

            if (NamedFamilyIndex.empty() && PartitionConfig->ColumnFamiliesSize() > 0) {
                for (size_t index = 0; index < PartitionConfig->ColumnFamiliesSize(); ++index) {
                    const auto& family = PartitionConfig->GetColumnFamilies(index);
                    if (family.HasName()) {
                        NamedFamilyIndex.emplace(family.GetName(), index);
                    }
                }
            }

            auto it = NamedFamilyIndex.find(name);
            if (it != NamedFamilyIndex.end()) {
                return PartitionConfig->MutableColumnFamilies(it->second);
            }

            NamedFamilyIndex.emplace(name, PartitionConfig->ColumnFamiliesSize());
            auto* family = PartitionConfig->AddColumnFamilies();
            family->SetName(name);
            return family;
        }

        bool ApplyStorageSettings(
                const Ydb::Table::StorageSettings& settings,
                Ydb::StatusIds::StatusCode* code,
                TString* error)
        {
            if (settings.has_tablet_commit_log0()) {
                auto* dst = MutableDefaultFamily()->MutableStorageConfig()->MutableSysLog();
                NPrivate::ApplyStoragePoolSettings(settings.tablet_commit_log0(), dst);
            }

            if (settings.has_tablet_commit_log1()) {
                auto* dst = MutableDefaultFamily()->MutableStorageConfig()->MutableLog();
                NPrivate::ApplyStoragePoolSettings(settings.tablet_commit_log1(), dst);
            }

            if (settings.has_external()) {
                auto* dst = MutableDefaultFamily()->MutableStorageConfig()->MutableExternal();
                NPrivate::ApplyStoragePoolSettings(settings.external(), dst);
            }

            switch (settings.store_external_blobs()) {
                case Ydb::FeatureFlag::STATUS_UNSPECIFIED:
                    break;
                case Ydb::FeatureFlag::ENABLED: {
                    if (!AppData()->FeatureFlags.GetEnablePublicApiExternalBlobs()) {
                        *code = Ydb::StatusIds::BAD_REQUEST;
                        *error = TStringBuilder()
                            << "Setting store_external_blobs to ENABLED is not allowed";
                        return false;
                    }
                    auto* dst = MutableDefaultFamily()->MutableStorageConfig();
                    // TODO: it probably needs to be configurable?
                    dst->SetExternalThreshold(512 * 1024);
                    break;
                }
                case Ydb::FeatureFlag::DISABLED: {
                    auto* dst = MutableDefaultFamily()->MutableStorageConfig();
                    if (dst->HasExternalThreshold()) {
                        dst->ClearExternalThreshold();
                    }
                    break;
                }
                default: {
                    *code = Ydb::StatusIds::BAD_REQUEST;
                    *error = TStringBuilder()
                        << "unknown store_external_blobs feature flag status "
                        << (ui32)settings.store_external_blobs();
                    return false;
                }
            }

            if (settings.has_external_data_channels_count()) {
                MutableDefaultFamily()->MutableStorageConfig()->SetExternalChannelsCount(settings.external_data_channels_count());
            }

            return true;
        }

        bool ApplyFamilySettings(
                const Ydb::Table::ColumnFamily& familySettings,
                Ydb::StatusIds::StatusCode* code,
                TString* error)
        {
            if (familySettings.name().empty()) {
                *code = Ydb::StatusIds::BAD_REQUEST;
                *error = "Missing column family name";
                return false;
            }

            auto* family = MutableNamedFamily(familySettings.name());

            if (familySettings.has_data()) {
                auto* dst = family->MutableStorageConfig()->MutableData();
                NPrivate::ApplyStoragePoolSettings(familySettings.data(), dst);
            }

            if (!NPrivate::ApplyFamilyCompressionSettings(familySettings, family, "column family", code, error)) {
                return false;
            }

            switch (familySettings.keep_in_memory()) {
                case Ydb::FeatureFlag::STATUS_UNSPECIFIED:
                    break;
                case Ydb::FeatureFlag::ENABLED:
                    if (!AppData()->FeatureFlags.GetEnablePublicApiKeepInMemory()) {
                        *code = Ydb::StatusIds::BAD_REQUEST;
                        *error = "Setting keep_in_memory to ENABLED is not allowed";
                        return false;
                    }
                    family->SetColumnCache(NKikimrSchemeOp::ColumnCacheEver);
                    break;
                case Ydb::FeatureFlag::DISABLED:
                    family->SetColumnCache(NKikimrSchemeOp::ColumnCacheNone);
                    break;
                default:
                    *code = Ydb::StatusIds::BAD_REQUEST;
                    *error = TStringBuilder()
                        << "Unsupported keep_in_memory value "
                        << (ui32)familySettings.keep_in_memory()
                        << " in column family '" << familySettings.name() << "'";
                    return false;
            }

            return NPrivate::ApplyFamilyCacheModeSettings(familySettings, family, "column family", code, error);
        }

    public:
        static bool IsDefaultFamily(const NKikimrSchemeOp::TFamilyDescription& family) {
            if (family.HasId() && family.GetId() == 0) {
                return true; // explicit id 0
            }
            if (!family.HasId() && !family.HasName()) {
                return true; // neither id nor name specified
            }
            return false;
        }

    public:
        NKikimrSchemeOp::TPartitionConfig* const PartitionConfig;
        bool Modified = false;

    private:
        THashMap<TString, size_t> NamedFamilyIndex;
        size_t DefaultFamilyIndex = -1;
    };

} // namespace NKikimr
