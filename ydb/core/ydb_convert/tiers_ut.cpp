#include "table_description.h"
#include "tiers.h"

#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/kqp.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/testlib/actor_helpers.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

#include <type_traits>

namespace NKikimr {
namespace {

Ydb::Table::CreateTableRequest MakeCreateTableRequest() {
    Ydb::Table::CreateTableRequest request;
    auto* key = request.add_columns();
    key->set_name("key");
    key->mutable_type()->set_type_id(Ydb::Type::UINT32);
    request.add_primary_key("key");
    return request;
}

template <bool IsTier>
struct TFamilySettingsFixture {
    using TSettings = std::conditional_t<IsTier, Ydb::Table::Tier, Ydb::Table::ColumnFamily>;
    using TManager = std::conditional_t<IsTier, TTierManager, TColumnFamilyManager>;

    NKikimrSchemeOp::TPartitionConfig Partition;
    TManager Manager{&Partition};

    NKikimrSchemeOp::TFamilyDescription* AddFamily() {
        if constexpr (IsTier) {
            return Partition.AddTiers()->MutableFamily();
        } else {
            return Partition.AddColumnFamilies();
        }
    }

    const NKikimrSchemeOp::TFamilyDescription& GetFamily() const {
        if constexpr (IsTier) {
            UNIT_ASSERT_VALUES_EQUAL(Partition.TiersSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(Partition.ColumnFamiliesSize(), 0);
            return Partition.GetTiers(0).GetFamily();
        } else {
            UNIT_ASSERT_VALUES_EQUAL(Partition.TiersSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(Partition.ColumnFamiliesSize(), 1);
            return Partition.GetColumnFamilies(0);
        }
    }

    bool Apply(const TSettings& settings, Ydb::StatusIds::StatusCode* code, TString* error) {
        if constexpr (IsTier) {
            return Manager.ApplyTierSettings(settings, code, error)
                && Manager.FinalizeCompressionLevels(code, error);
        } else {
            return Manager.ApplyFamilySettings(settings, code, error);
        }
    }
};

template <typename TCallback>
void ForTierAlterRequests(TCallback&& callback) {
    for (const bool add : {false, true}) {
        Ydb::Table::AlterTableRequest publicRequest;
        callback(publicRequest, add);
        NKikimrKqp::TKqpAlterTableRequest internalRequest;
        callback(internalRequest, add);
    }
}

TTableProfiles DefaultTierProfile() {
    NKikimrConfig::TTableProfilesConfig config;
    auto* profile = config.AddTableProfiles();
    profile->SetName("default");
    profile->SetStoragePolicy("hot");
    auto* storage = config.AddStoragePolicies();
    storage->SetName("hot");
    auto* family = storage->AddColumnFamilies();
    family->SetId(0);
    family->SetColumnCodec(NKikimrSchemeOp::ColumnCodecZSTD);
    family->SetColumnCodecLevel(5);
    family->SetColumnCacheMode(NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
    family->MutableStorageConfig()->MutableData()->SetPreferredPoolKind("rot");
    family->MutableStorageConfig()->MutableData()->SetAllowOtherKinds(true);
    family->MutableStorageConfig()->MutableSysLog()->SetPreferredPoolKind("log");
    family->MutableStorageConfig()->MutableExternal()->SetPreferredPoolKind("external");
    return TTableProfiles(config);
}

} // namespace

Y_UNIT_TEST_SUITE(ConvertTableTiers) {
    Y_UNIT_TEST(CreatePreservesAllTierSettings) {
        TActorSystemStub actorSystem;
        actorSystem.AppData.FeatureFlags.SetEnableTableCacheModes(true);
        auto request = MakeCreateTableRequest();

        auto* defaultTier = request.add_tiers();
        defaultTier->set_name("default");
        defaultTier->mutable_data()->set_media("ssd");
        defaultTier->set_compression(Ydb::Table::Tier::COMPRESSION_NONE);
        defaultTier->set_cache_mode(Ydb::Table::Tier::CACHE_MODE_IN_MEMORY);
        auto* archive = request.add_tiers();
        archive->set_name("archive");
        archive->mutable_data()->set_media("rot");
        archive->set_compression(Ydb::Table::Tier::COMPRESSION_ZSTD);
        archive->set_compression_level(0);
        archive->set_cache_mode(Ydb::Table::Tier::CACHE_MODE_REGULAR);

        NKikimrSchemeOp::TModifyScheme scheme;
        auto code = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT_C(FillTableDescription(scheme, request, TTableProfiles{}, code, error), error);
        const auto& tiers = scheme.GetCreateTable().GetPartitionConfig().GetTiers();
        UNIT_ASSERT_VALUES_EQUAL(tiers.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(tiers[0].GetFamily().GetName(), "default");
        UNIT_ASSERT_VALUES_EQUAL(tiers[0].GetFamily().GetStorageConfig().GetData().GetPreferredPoolKind(), "ssd");
        UNIT_ASSERT(!tiers[0].GetFamily().GetStorageConfig().GetData().GetAllowOtherKinds());
        UNIT_ASSERT(!tiers[0].GetFamily().GetStorageConfig().HasExternal());
        UNIT_ASSERT(tiers[0].GetFamily().GetColumnCodec() == NKikimrSchemeOp::ColumnCodecPlain);
        UNIT_ASSERT(tiers[0].GetFamily().GetColumnCacheMode() == NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
        UNIT_ASSERT_VALUES_EQUAL(tiers[1].GetFamily().GetName(), "archive");
        UNIT_ASSERT_VALUES_EQUAL(tiers[1].GetFamily().GetStorageConfig().GetData().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT(!tiers[1].GetFamily().GetStorageConfig().GetData().GetAllowOtherKinds());
        UNIT_ASSERT_VALUES_EQUAL(tiers[1].GetFamily().GetStorageConfig().GetExternal().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT(!tiers[1].GetFamily().GetStorageConfig().GetExternal().GetAllowOtherKinds());
        UNIT_ASSERT(tiers[1].GetFamily().GetColumnCodec() == NKikimrSchemeOp::ColumnCodecZSTD);
        UNIT_ASSERT(tiers[1].GetFamily().HasColumnCodecLevel());
        UNIT_ASSERT_VALUES_EQUAL(tiers[1].GetFamily().GetColumnCodecLevel(), 0);
        UNIT_ASSERT(tiers[1].GetFamily().HasColumnCacheMode());
        UNIT_ASSERT(tiers[1].GetFamily().GetColumnCacheMode() == NKikimrSchemeOp::ColumnCacheModeRegular);
        for (const auto& description : tiers) {
            const auto& tier = description.GetFamily();
            UNIT_ASSERT(!tier.HasId());
            UNIT_ASSERT(!tier.HasKeyIndexInDescriptor());
            UNIT_ASSERT(!tier.HasGroupIndexesInDescriptor());
        }
    }

    Y_UNIT_TEST(CreateRejectsDuplicateTierNames) {
        TActorSystemStub actorSystem;
        auto request = MakeCreateTableRequest();
        for (const auto* pool : {"ssd", "rot"}) {
            auto* tier = request.add_tiers();
            tier->set_name("cold");
            tier->mutable_data()->set_media(pool);
        }

        NKikimrSchemeOp::TModifyScheme scheme;
        auto code = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT(!FillTableDescription(scheme, request, TTableProfiles{}, code, error));
        UNIT_ASSERT(code == Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(error, "Tier cold specified more than once");
    }

    Y_UNIT_TEST(DefaultTierIsNotFoldedIntoFamily) {
        TActorSystemStub actorSystem;
        auto request = MakeCreateTableRequest();
        auto* family = request.add_column_families();
        family->set_name("default");
        family->set_compression(Ydb::Table::ColumnFamily::COMPRESSION_LZ4);
        auto* tier = request.add_tiers();
        tier->set_name("default");
        tier->set_compression(Ydb::Table::Tier::COMPRESSION_NONE);

        NKikimrSchemeOp::TModifyScheme scheme;
        auto code = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT_C(FillTableDescription(scheme, request, DefaultTierProfile(), code, error), error);
        const auto& partition = scheme.GetCreateTable().GetPartitionConfig();
        UNIT_ASSERT_VALUES_EQUAL(partition.ColumnFamiliesSize(), 1);
        UNIT_ASSERT(partition.GetColumnFamilies(0).GetColumnCodec() == NKikimrSchemeOp::ColumnCodecLZ4);
        UNIT_ASSERT_VALUES_EQUAL(partition.TiersSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(partition.GetTiers(0).GetFamily().GetName(), "default");
        UNIT_ASSERT(partition.GetTiers(0).GetFamily().GetColumnCodec() == NKikimrSchemeOp::ColumnCodecPlain);
        // SchemeShard must see both definitions to detect conflicting settings.
    }

    Y_UNIT_TEST(DefaultTierOverridesProfileSettings) {
        TActorSystemStub actorSystem;
        actorSystem.AppData.FeatureFlags.SetEnableTableCacheModes(true);
        auto request = MakeCreateTableRequest();
        auto* tier = request.add_tiers();
        tier->set_name("default");
        tier->set_compression(Ydb::Table::Tier::COMPRESSION_LZ4);
        tier->set_cache_mode(Ydb::Table::Tier::CACHE_MODE_REGULAR);
        tier->mutable_data()->set_media("ssd");

        NKikimrSchemeOp::TModifyScheme scheme;
        auto code = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT_C(FillTableDescription(scheme, request, DefaultTierProfile(), code, error), error);
        const auto& partition = scheme.GetCreateTable().GetPartitionConfig();
        UNIT_ASSERT_VALUES_EQUAL(partition.ColumnFamiliesSize(), 1);
        const auto& family = partition.GetColumnFamilies(0);
        // Only explicitly overridden profile values are removed. SchemeShard
        // will apply the default tier without mistaking the profile for FAMILY.
        UNIT_ASSERT(!family.HasColumnCodec());
        UNIT_ASSERT(!family.HasColumnCodecLevel());
        UNIT_ASSERT(!family.HasColumnCacheMode());
        UNIT_ASSERT(!family.GetStorageConfig().GetData().HasPreferredPoolKind());
        UNIT_ASSERT(!family.GetStorageConfig().GetData().HasAllowOtherKinds());
        UNIT_ASSERT_VALUES_EQUAL(family.GetStorageConfig().GetSysLog().GetPreferredPoolKind(), "log");
        UNIT_ASSERT_VALUES_EQUAL(family.GetStorageConfig().GetExternal().GetPreferredPoolKind(), "external");
        const auto& result = partition.GetTiers(0).GetFamily();
        UNIT_ASSERT(result.GetColumnCodec() == NKikimrSchemeOp::ColumnCodecLZ4);
        UNIT_ASSERT(!result.HasColumnCodecLevel());
        UNIT_ASSERT(result.GetColumnCacheMode() == NKikimrSchemeOp::ColumnCacheModeRegular);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStorageConfig().GetData().GetPreferredPoolKind(), "ssd");
        UNIT_ASSERT(!result.GetStorageConfig().GetData().GetAllowOtherKinds());
    }

    Y_UNIT_TEST(DefaultTierPreservesUnspecifiedProfileSettings) {
        TActorSystemStub actorSystem;
        auto request = MakeCreateTableRequest();
        auto* tier = request.add_tiers();
        tier->set_name("default");
        tier->set_compression_level(0);

        NKikimrSchemeOp::TModifyScheme scheme;
        auto code = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT_C(FillTableDescription(scheme, request, DefaultTierProfile(), code, error), error);
        const auto& partition = scheme.GetCreateTable().GetPartitionConfig();
        UNIT_ASSERT_VALUES_EQUAL(partition.ColumnFamiliesSize(), 1);
        const auto& family = partition.GetColumnFamilies(0);
        UNIT_ASSERT(family.GetColumnCodec() == NKikimrSchemeOp::ColumnCodecZSTD);
        UNIT_ASSERT(!family.HasColumnCodecLevel());
        UNIT_ASSERT(family.GetColumnCacheMode() == NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
        UNIT_ASSERT_VALUES_EQUAL(family.GetStorageConfig().GetData().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT(family.GetStorageConfig().GetData().GetAllowOtherKinds());
        const auto& result = partition.GetTiers(0).GetFamily();
        UNIT_ASSERT(!result.HasColumnCodec());
        UNIT_ASSERT(result.HasColumnCodecLevel());
        UNIT_ASSERT_VALUES_EQUAL(result.GetColumnCodecLevel(), 0);
        UNIT_ASSERT(!result.HasColumnCacheMode());
        UNIT_ASSERT(!result.HasStorageConfig());
    }

    Y_UNIT_TEST(TierOnlyAlterPreservesFieldPresence) {
        TActorSystemStub actorSystem;
        ForTierAlterRequests([](auto& request, bool add) {
            request.set_path("/Root/Table");
            auto* tier = add ? request.add_add_tiers() : request.add_alter_tiers();
            tier->set_name("archive");
            tier->set_compression_level(0);

            const auto operations = GetAlterOperationKinds(&request);
            UNIT_ASSERT_VALUES_EQUAL(operations.size(), 1);
            UNIT_ASSERT(operations.contains(EAlterOperationKind::Common));
            NKikimrSchemeOp::TModifyScheme scheme;
            auto code = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT_C(BuildAlterTableModifyScheme(&request, &scheme, TTableProfiles{}, TPathId{}, code, error), error);
            UNIT_ASSERT(scheme.GetAlterTable().HasPartitionConfig());
            const auto& partition = scheme.GetAlterTable().GetPartitionConfig();
            UNIT_ASSERT_VALUES_EQUAL(partition.TiersSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(partition.ColumnFamiliesSize(), 0);
            const auto& result = partition.GetTiers(0).GetFamily();
            UNIT_ASSERT_VALUES_EQUAL(result.GetName(), "archive");
            UNIT_ASSERT(result.HasColumnCodecLevel());
            UNIT_ASSERT_VALUES_EQUAL(result.GetColumnCodecLevel(), 0);
            UNIT_ASSERT(!result.HasColumnCodec());
            UNIT_ASSERT(!result.HasColumnCacheMode());
            UNIT_ASSERT(!result.HasStorageConfig());
            UNIT_ASSERT(!result.HasId());
            UNIT_ASSERT(!result.HasKeyIndexInDescriptor());
            UNIT_ASSERT(!result.HasGroupIndexesInDescriptor());
        });
    }

    Y_UNIT_TEST(AlterCombinesSettingsByTierName) {
        TActorSystemStub actorSystem;
        ForTierAlterRequests([](auto& request, bool) {
            request.set_path("/Root/Table");
            auto* add = request.add_add_tiers();
            add->set_name("archive");
            add->mutable_data()->set_media("rot");
            auto* alter = request.add_alter_tiers();
            alter->set_name("archive");
            alter->set_compression(Ydb::Table::Tier::COMPRESSION_ZSTD);
            alter->set_compression_level(7);

            NKikimrSchemeOp::TModifyScheme scheme;
            auto code = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT_C(BuildAlterTableModifyScheme(&request, &scheme, TTableProfiles{}, TPathId{}, code, error), error);
            const auto& partition = scheme.GetAlterTable().GetPartitionConfig();
            UNIT_ASSERT_VALUES_EQUAL(partition.TiersSize(), 1);
            const auto& tier = partition.GetTiers(0).GetFamily();
            UNIT_ASSERT_VALUES_EQUAL(tier.GetName(), "archive");
            UNIT_ASSERT_VALUES_EQUAL(tier.GetStorageConfig().GetData().GetPreferredPoolKind(), "rot");
            UNIT_ASSERT_VALUES_EQUAL(tier.GetStorageConfig().GetExternal().GetPreferredPoolKind(), "rot");
            UNIT_ASSERT(tier.GetColumnCodec() == NKikimrSchemeOp::ColumnCodecZSTD);
            UNIT_ASSERT_VALUES_EQUAL(tier.GetColumnCodecLevel(), 7);
        });
    }

    Y_UNIT_TEST(AlterValidatesCompressionLevelsPerTierAfterMerge) {
        TActorSystemStub actorSystem;
        ForTierAlterRequests([](auto& request, bool add) {
            using TTier = Ydb::Table::Tier;
            request.set_path("/Root/Table");
            auto* level = add ? request.add_add_tiers() : request.add_alter_tiers();
            level->set_name("cold");
            level->set_compression_level(0);
            auto* archive = request.add_alter_tiers();
            archive->set_name("archive");
            archive->set_compression(TTier::COMPRESSION_LZ4);
            auto* codec = request.add_alter_tiers();
            codec->set_name("cold");
            codec->set_compression(TTier::COMPRESSION_NONE);

            NKikimrSchemeOp::TModifyScheme invalid;
            auto code = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT(!BuildAlterTableModifyScheme(&request, &invalid, TTableProfiles{}, TPathId{}, code, error));
            UNIT_ASSERT(code == Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT_STRING_CONTAINS(error, "COMPRESSION_LEVEL is supported only for ZSTD compression");

            // The final codec is ZSTD, so the intermediate NONE must not discard the explicit zero.
            auto* last = request.add_alter_tiers();
            last->set_name("cold");
            last->set_compression(TTier::COMPRESSION_ZSTD);
            NKikimrSchemeOp::TModifyScheme valid;
            code = Ydb::StatusIds::SUCCESS;
            error.clear();
            UNIT_ASSERT_C(BuildAlterTableModifyScheme(&request, &valid, TTableProfiles{}, TPathId{}, code, error), error);
            const auto& tiers = valid.GetAlterTable().GetPartitionConfig().GetTiers();
            UNIT_ASSERT_VALUES_EQUAL(tiers.size(), 2);
            UNIT_ASSERT(tiers[0].GetFamily().GetColumnCodec() == NKikimrSchemeOp::ColumnCodecZSTD);
            UNIT_ASSERT(tiers[0].GetFamily().HasColumnCodecLevel());
            UNIT_ASSERT_VALUES_EQUAL(tiers[0].GetFamily().GetColumnCodecLevel(), 0);
            UNIT_ASSERT(!tiers[1].GetFamily().HasColumnCodecLevel());
        });
    }

    Y_UNIT_TEST_TWIN(PartialSettingsPreserveExistingSettings, IsTier) {
        TActorSystemStub actorSystem;
        TFamilySettingsFixture<IsTier> fixture;
        auto* original = fixture.AddFamily();
        original->SetName("archive");
        original->SetId(42);
        original->MutableStorageConfig()->MutableData()->SetPreferredPoolKind("rot");
        original->MutableStorageConfig()->MutableData()->SetAllowOtherKinds(false);
        if constexpr (IsTier) {
            original->SetIsNamedTier(true);
            original->MutableStorageConfig()->MutableExternal()->SetPreferredPoolKind("external");
            original->MutableStorageConfig()->MutableExternal()->SetAllowOtherKinds(false);
        }
        original->SetColumnCodec(NKikimrSchemeOp::ColumnCodecZSTD);
        original->SetColumnCodecLevel(7);
        original->SetColumnCacheMode(NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
        original->SetKeyIndexInDescriptor(false);
        original->SetGroupIndexesInDescriptor(false);

        using TSettings = typename TFamilySettingsFixture<IsTier>::TSettings;
        TSettings change;
        change.set_name("archive");
        change.set_compression_level(0);
        auto code = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT_C(fixture.Apply(change, &code, &error), error);
        UNIT_ASSERT(fixture.Manager.Modified);
        const auto& family = fixture.GetFamily();
        UNIT_ASSERT_VALUES_EQUAL(family.GetId(), 42);
        UNIT_ASSERT_VALUES_EQUAL(family.GetStorageConfig().GetData().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT(!family.GetStorageConfig().GetData().GetAllowOtherKinds());
        if constexpr (IsTier) {
            UNIT_ASSERT_VALUES_EQUAL(family.GetStorageConfig().GetExternal().GetPreferredPoolKind(), "external");
            UNIT_ASSERT(!family.GetStorageConfig().GetExternal().GetAllowOtherKinds());
        } else {
            UNIT_ASSERT(!family.GetStorageConfig().HasExternal());
        }
        UNIT_ASSERT_VALUES_EQUAL(family.GetIsNamedTier(), IsTier);
        UNIT_ASSERT(family.GetColumnCodec() == NKikimrSchemeOp::ColumnCodecZSTD);
        UNIT_ASSERT_VALUES_EQUAL(family.GetColumnCodecLevel(), 0);
        UNIT_ASSERT(family.GetColumnCacheMode() == NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
        UNIT_ASSERT(family.HasKeyIndexInDescriptor() && !family.GetKeyIndexInDescriptor());
        UNIT_ASSERT(family.HasGroupIndexesInDescriptor() && !family.GetGroupIndexesInDescriptor());

        change.clear_compression_level();
        change.set_compression(TSettings::COMPRESSION_LZ4);
        UNIT_ASSERT_C(fixture.Apply(change, &code, &error), error);
        UNIT_ASSERT(family.GetColumnCodec() == NKikimrSchemeOp::ColumnCodecLZ4);
        UNIT_ASSERT(!family.HasColumnCodecLevel());
        UNIT_ASSERT_VALUES_EQUAL(family.GetId(), 42);
        UNIT_ASSERT(family.GetColumnCacheMode() == NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
    }

    Y_UNIT_TEST_TWIN(RejectsInvalidSettingsAndDisabledCacheMode, IsTier) {
        TActorSystemStub actorSystem;
        TFamilySettingsFixture<IsTier> fixture;
        auto code = Ydb::StatusIds::SUCCESS;
        TString error;
        using TSettings = typename TFamilySettingsFixture<IsTier>::TSettings;
        TSettings settings;
        UNIT_ASSERT(!fixture.Apply(settings, &code, &error));
        UNIT_ASSERT(code == Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(error, IsTier ? "Missing tier name" : "Missing column family name");

        settings.set_name("archive");
        settings.set_compression(static_cast<typename TSettings::Compression>(999));
        UNIT_ASSERT(!fixture.Apply(settings, &code, &error));
        UNIT_ASSERT_STRING_CONTAINS(error, "Unsupported compression value");
        settings.clear_compression();
        settings.set_cache_mode(static_cast<typename TSettings::CacheMode>(999));
        UNIT_ASSERT(!fixture.Apply(settings, &code, &error));
        UNIT_ASSERT_STRING_CONTAINS(error, "Unsupported cache mode value");

        actorSystem.AppData.FeatureFlags.SetEnableTableCacheModes(false);
        for (const auto mode : {TSettings::CACHE_MODE_REGULAR, TSettings::CACHE_MODE_IN_MEMORY}) {
            settings.set_cache_mode(mode);
            UNIT_ASSERT(!fixture.Apply(settings, &code, &error));
            UNIT_ASSERT_STRING_CONTAINS(error, "Setting cache_mode is not allowed");
        }
        settings.clear_cache_mode();
        UNIT_ASSERT_C(fixture.Apply(settings, &code, &error), error);
        UNIT_ASSERT(!fixture.GetFamily().HasColumnCacheMode());
        actorSystem.AppData.FeatureFlags.SetEnableTableCacheModes(true);
        settings.set_cache_mode(TSettings::CACHE_MODE_REGULAR);
        UNIT_ASSERT_C(fixture.Apply(settings, &code, &error), error);
        UNIT_ASSERT(fixture.GetFamily().HasColumnCacheMode());
        UNIT_ASSERT(fixture.GetFamily().GetColumnCacheMode() == NKikimrSchemeOp::ColumnCacheModeRegular);
    }

    Y_UNIT_TEST(UnrelatedAlterDoesNotAddTierSettings) {
        TActorSystemStub actorSystem;
        ForTierAlterRequests([](auto& request, bool) {
            request.set_path("/Root/Table");
            request.add_drop_columns("old");
            NKikimrSchemeOp::TModifyScheme scheme;
            auto code = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT_C(BuildAlterTableModifyScheme(&request, &scheme, TTableProfiles{}, TPathId{}, code, error), error);
            // Existing settings conversion may leave an empty PartitionConfig.
            UNIT_ASSERT_VALUES_EQUAL(scheme.GetAlterTable().GetPartitionConfig().ByteSizeLong(), 0);
        });
    }

    Y_UNIT_TEST(ColumnTablesRejectTiers) {
        TActorSystemStub actorSystem;
        Ydb::Table::CreateTableRequest request;
        request.add_tiers()->set_name("archive");
        NKikimrSchemeOp::TModifyScheme scheme;
        auto code = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT(!FillColumnTableDescription(scheme, request, code, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "TIER is not supported for column tables");
        ForTierAlterRequests([](auto& request, bool add) {
            request.set_path("/Root/Table");
            (add ? request.add_add_tiers() : request.add_alter_tiers())->set_name("archive");
            NKikimrSchemeOp::TModifyScheme scheme;
            auto code = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT(!BuildAlterColumnTableModifyScheme(&request, &scheme,
                NYql::TKikimrTableMetadataPtr{}, code, error));
            UNIT_ASSERT(code == Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT_STRING_CONTAINS(error, "TIER is not supported for column tables");
        });
    }
}

} // namespace NKikimr
