#include "table_description.h"
#include "tiers.h"

#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/kqp.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/testlib/actor_helpers.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {
namespace {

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
        Ydb::Table::CreateTableRequest request;
        auto* key = request.add_columns();
        key->set_name("key");
        key->mutable_type()->set_type_id(Ydb::Type::UINT32);
        request.add_primary_key("key");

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
        UNIT_ASSERT_VALUES_EQUAL(tiers[0].GetName(), "default");
        UNIT_ASSERT_VALUES_EQUAL(tiers[0].GetStorageConfig().GetPreferredPoolKind(), "ssd");
        UNIT_ASSERT(!tiers[0].GetStorageConfig().GetAllowOtherKinds());
        UNIT_ASSERT(tiers[0].GetCodec() == NKikimrSchemeOp::ColumnCodecPlain);
        UNIT_ASSERT(tiers[0].GetCacheMode() == NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
        UNIT_ASSERT_VALUES_EQUAL(tiers[1].GetName(), "archive");
        UNIT_ASSERT_VALUES_EQUAL(tiers[1].GetStorageConfig().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT(!tiers[1].GetStorageConfig().GetAllowOtherKinds());
        UNIT_ASSERT(tiers[1].GetCodec() == NKikimrSchemeOp::ColumnCodecZSTD);
        UNIT_ASSERT(tiers[1].HasCodecLevel());
        UNIT_ASSERT_VALUES_EQUAL(tiers[1].GetCodecLevel(), 0);
        UNIT_ASSERT(tiers[1].HasCacheMode());
        UNIT_ASSERT(tiers[1].GetCacheMode() == NKikimrSchemeOp::ColumnCacheModeRegular);
        for (const auto& tier : tiers) {
            UNIT_ASSERT(!tier.HasId());
            UNIT_ASSERT(!tier.HasKeyIndexInDescriptor());
            UNIT_ASSERT(!tier.HasGroupIndexesInDescriptor());
        }
    }

    Y_UNIT_TEST(DefaultTierIsNotFoldedIntoFamily) {
        TActorSystemStub actorSystem;
        Ydb::Table::CreateTableRequest request;
        auto* key = request.add_columns();
        key->set_name("key");
        key->mutable_type()->set_type_id(Ydb::Type::UINT32);
        request.add_primary_key("key");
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
        UNIT_ASSERT_VALUES_EQUAL(partition.GetTiers(0).GetName(), "default");
        UNIT_ASSERT(partition.GetTiers(0).GetCodec() == NKikimrSchemeOp::ColumnCodecPlain);
        // SchemeShard must see both definitions to detect conflicting settings.
    }

    Y_UNIT_TEST(DefaultTierOverridesProfileSettings) {
        TActorSystemStub actorSystem;
        actorSystem.AppData.FeatureFlags.SetEnableTableCacheModes(true);
        Ydb::Table::CreateTableRequest request;
        auto* key = request.add_columns();
        key->set_name("key");
        key->mutable_type()->set_type_id(Ydb::Type::UINT32);
        request.add_primary_key("key");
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
        const auto& result = partition.GetTiers(0);
        UNIT_ASSERT(result.GetCodec() == NKikimrSchemeOp::ColumnCodecLZ4);
        UNIT_ASSERT(!result.HasCodecLevel());
        UNIT_ASSERT(result.GetCacheMode() == NKikimrSchemeOp::ColumnCacheModeRegular);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStorageConfig().GetPreferredPoolKind(), "ssd");
        UNIT_ASSERT(!result.GetStorageConfig().GetAllowOtherKinds());
    }

    Y_UNIT_TEST(DefaultTierPreservesUnspecifiedProfileSettings) {
        TActorSystemStub actorSystem;
        Ydb::Table::CreateTableRequest request;
        auto* key = request.add_columns();
        key->set_name("key");
        key->mutable_type()->set_type_id(Ydb::Type::UINT32);
        request.add_primary_key("key");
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
        const auto& result = partition.GetTiers(0);
        UNIT_ASSERT(!result.HasCodec());
        UNIT_ASSERT(result.HasCodecLevel());
        UNIT_ASSERT_VALUES_EQUAL(result.GetCodecLevel(), 0);
        UNIT_ASSERT(!result.HasCacheMode());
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
            const auto& result = partition.GetTiers(0);
            UNIT_ASSERT_VALUES_EQUAL(result.GetName(), "archive");
            UNIT_ASSERT(result.HasCodecLevel());
            UNIT_ASSERT_VALUES_EQUAL(result.GetCodecLevel(), 0);
            UNIT_ASSERT(!result.HasCodec());
            UNIT_ASSERT(!result.HasCacheMode());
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
            const auto& tier = partition.GetTiers(0);
            UNIT_ASSERT_VALUES_EQUAL(tier.GetName(), "archive");
            UNIT_ASSERT_VALUES_EQUAL(tier.GetStorageConfig().GetPreferredPoolKind(), "rot");
            UNIT_ASSERT(tier.GetCodec() == NKikimrSchemeOp::ColumnCodecZSTD);
            UNIT_ASSERT_VALUES_EQUAL(tier.GetCodecLevel(), 7);
        });
    }

    Y_UNIT_TEST(PartialSettingsPreserveExistingTier) {
        TActorSystemStub actorSystem;
        NKikimrSchemeOp::TPartitionConfig partition;
        auto* original = partition.AddTiers();
        original->SetName("archive");
        original->SetId(42);
        original->MutableStorageConfig()->SetPreferredPoolKind("rot");
        original->MutableStorageConfig()->SetAllowOtherKinds(false);
        original->SetCodec(NKikimrSchemeOp::ColumnCodecZSTD);
        original->SetCodecLevel(7);
        original->SetCacheMode(NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
        original->SetKeyIndexInDescriptor(false);
        original->SetGroupIndexesInDescriptor(false);

        TTierManager manager(&partition);
        Ydb::Table::Tier change;
        change.set_name("archive");
        change.set_compression_level(0);
        auto code = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT_C(manager.ApplyTierSettings(change, &code, &error), error);
        UNIT_ASSERT(manager.Modified);
        UNIT_ASSERT_VALUES_EQUAL(partition.TiersSize(), 1);
        const auto& tier = partition.GetTiers(0);
        UNIT_ASSERT_VALUES_EQUAL(tier.GetId(), 42);
        UNIT_ASSERT_VALUES_EQUAL(tier.GetStorageConfig().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT(!tier.GetStorageConfig().GetAllowOtherKinds());
        UNIT_ASSERT(tier.GetCodec() == NKikimrSchemeOp::ColumnCodecZSTD);
        UNIT_ASSERT_VALUES_EQUAL(tier.GetCodecLevel(), 0);
        UNIT_ASSERT(tier.GetCacheMode() == NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
        UNIT_ASSERT(tier.HasKeyIndexInDescriptor() && !tier.GetKeyIndexInDescriptor());
        UNIT_ASSERT(tier.HasGroupIndexesInDescriptor() && !tier.GetGroupIndexesInDescriptor());

        change.clear_compression_level();
        change.set_compression(Ydb::Table::Tier::COMPRESSION_LZ4);
        UNIT_ASSERT_C(manager.ApplyTierSettings(change, &code, &error), error);
        UNIT_ASSERT(tier.GetCodec() == NKikimrSchemeOp::ColumnCodecLZ4);
        UNIT_ASSERT(!tier.HasCodecLevel());
        UNIT_ASSERT_VALUES_EQUAL(tier.GetId(), 42);
        UNIT_ASSERT(tier.GetCacheMode() == NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
    }

    Y_UNIT_TEST(RejectsInvalidSettingsAndDisabledCacheMode) {
        TActorSystemStub actorSystem;
        NKikimrSchemeOp::TPartitionConfig partition;
        TTierManager manager(&partition);
        auto code = Ydb::StatusIds::SUCCESS;
        TString error;
        Ydb::Table::Tier settings;
        UNIT_ASSERT(!manager.ApplyTierSettings(settings, &code, &error));
        UNIT_ASSERT(code == Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(error, "Missing tier name");

        settings.set_name("archive");
        settings.set_compression(static_cast<Ydb::Table::Tier::Compression>(999));
        UNIT_ASSERT(!manager.ApplyTierSettings(settings, &code, &error));
        UNIT_ASSERT_STRING_CONTAINS(error, "Unsupported compression value");
        settings.clear_compression();
        settings.set_cache_mode(static_cast<Ydb::Table::Tier::CacheMode>(999));
        UNIT_ASSERT(!manager.ApplyTierSettings(settings, &code, &error));
        UNIT_ASSERT_STRING_CONTAINS(error, "Unsupported cache mode value");

        actorSystem.AppData.FeatureFlags.SetEnableTableCacheModes(false);
        for (const auto mode : {Ydb::Table::Tier::CACHE_MODE_REGULAR, Ydb::Table::Tier::CACHE_MODE_IN_MEMORY}) {
            settings.set_cache_mode(mode);
            UNIT_ASSERT(!manager.ApplyTierSettings(settings, &code, &error));
            UNIT_ASSERT_STRING_CONTAINS(error, "Setting cache_mode is not allowed");
        }
        settings.clear_cache_mode();
        UNIT_ASSERT_C(manager.ApplyTierSettings(settings, &code, &error), error);
        UNIT_ASSERT(!partition.GetTiers(0).HasCacheMode());
        actorSystem.AppData.FeatureFlags.SetEnableTableCacheModes(true);
        settings.set_cache_mode(Ydb::Table::Tier::CACHE_MODE_REGULAR);
        UNIT_ASSERT_C(manager.ApplyTierSettings(settings, &code, &error), error);
        UNIT_ASSERT(partition.GetTiers(0).HasCacheMode());
        UNIT_ASSERT(partition.GetTiers(0).GetCacheMode() == NKikimrSchemeOp::ColumnCacheModeRegular);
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
