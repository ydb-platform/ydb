#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/grpc_services/service_table.h>

namespace NKikimr::NKqp {

namespace {

TKikimrSettings TierTestSettings() {
    TKikimrSettings settings;
    settings.SetWithSampleTables(false);
    settings.SetStoragePools({{"ssd", "/Root:ssd"}, {"rot", "/Root:rot"}});
    return settings;
}

TKikimrSettings TierSqlSettings(bool nativeParser, bool tierDdl) {
    auto settings = TierTestSettings();
    auto* config = settings.AppConfig.MutableTableServiceConfig();
    config->SetEnableNewYqlParser(nativeParser);
    config->SetEnableNativeTierDDL(tierDdl);
    return settings;
}

void AssertSuccess(const NYdb::TStatus& result) {
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
}

void EnableTiers(TKikimrRunner& kikimr) {
    auto& flags = kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags;
    flags.SetEnableDataTiering(true);
    flags.SetEnableTableCacheModes(true);
}

NKikimrSchemeOp::TPartitionConfig DescribeConfig(TKikimrRunner& kikimr) {
    const auto result = kikimr.GetTestClient().Ls("/Root/T");
    UNIT_ASSERT_C(result->Record.GetPathDescription().HasTable(), result->Record.DebugString());
    const auto& table = result->Record.GetPathDescription().GetTable();
    UNIT_ASSERT_C(table.HasPartitionConfig(), result->Record.DebugString());
    return table.GetPartitionConfig();
}

const NKikimrSchemeOp::TFamilyDescription& FindTier(
        const NKikimrSchemeOp::TPartitionConfig& config, const TString& name) {
    const NKikimrSchemeOp::TFamilyDescription* found = nullptr;
    for (const auto& tier : config.GetTiers()) {
        const auto& family = tier.GetFamily();
        if (family.GetName() == name) {
            UNIT_ASSERT_C(!found, "Duplicate stored tier " << name);
            found = &family;
        }
    }
    UNIT_ASSERT_C(found, "Missing stored tier " << name);
    return *found;
}

const NKikimrSchemeOp::TFamilyDescription& DefaultFamily(
        const NKikimrSchemeOp::TPartitionConfig& config) {
    const NKikimrSchemeOp::TFamilyDescription* found = nullptr;
    for (const auto& family : config.GetColumnFamilies()) {
        if (family.GetId() == 0) {
            found = &family;
        }
    }
    UNIT_ASSERT_C(found, "Missing default column family");
    return *found;
}

Ydb::Table::CreateTableRequest PublicCreateRequest(const TString& path) {
    Ydb::Table::CreateTableRequest request;
    request.set_path(path);
    auto* key = request.add_columns();
    key->set_name("Key");
    key->mutable_type()->set_type_id(Ydb::Type::UINT64);
    key->set_not_null(true);
    request.add_primary_key("Key");
    return request;
}

template <typename TResponse, typename TRequest>
TResponse TableRpc(TKikimrRunner& kikimr, TRequest request) {
    using TEvRequest = NGRpcService::TGrpcRequestOperationCall<TRequest, TResponse>;
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    const auto response = runtime.WaitFuture(NRpcService::DoLocalRpc<TEvRequest>(
        std::move(request), "/Root", Nothing(), runtime.GetActorSystem(0)));
    UNIT_ASSERT_C(response.operation().ready(), response.DebugString());
    return response;
}

void AssertTableMissing(TKikimrRunner& kikimr, const TString& path) {
    const auto described = kikimr.GetTestClient().Ls(path);
    UNIT_ASSERT_C(described->Record.GetSchemeStatus() == NKikimrScheme::StatusPathDoesNotExist,
        described->Record.DebugString());
}

} // namespace

Y_UNIT_TEST_SUITE(KqpSchemeTiers) {
    Y_UNIT_TEST_QUAD(NativeTierDDLFlags, NativeParser, TierDDL) {
        auto settings = TierSqlSettings(NativeParser, TierDDL);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(false);
        TKikimrRunner kikimr(settings);
        EnableTiers(kikimr);
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto execute = [&](const TString& sql) {
            return session.ExecuteSchemeQuery(sql).ExtractValueSync();
        };
        AssertSuccess(execute("CREATE TABLE T (Key Uint64, tier String, PRIMARY KEY (Key));"));
        AssertSuccess(execute("ALTER TABLE T ADD COLUMN Added String;"));

        const bool enabled = NativeParser && TierDDL;
        const auto add = execute("ALTER TABLE T ADD TIER tier ();");
        UNIT_ASSERT_VALUES_EQUAL_C(add.IsSuccess(), enabled, add.GetIssues().ToString());
        const auto alter = execute("ALTER TABLE T ALTER TIER tier SET COMPRESSION 'lz4';");
        UNIT_ASSERT_VALUES_EQUAL_C(alter.IsSuccess(), enabled, alter.GetIssues().ToString());
        const auto config = DescribeConfig(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(config.TiersSize(), enabled ? 1 : 0);
        if (enabled) {
            UNIT_ASSERT(FindTier(config, "tier").GetColumnCodec() == NKikimrSchemeOp::ColumnCodecLZ4);
            kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableDataTiering(false);
            const auto disabled = execute("ALTER TABLE T ADD TIER archive ();");
            UNIT_ASSERT(!disabled.IsSuccess());
            UNIT_ASSERT_STRING_CONTAINS(disabled.GetIssues().ToString(), "Data tiering is not enabled");
            UNIT_ASSERT_VALUES_EQUAL(DescribeConfig(kikimr).TiersSize(), 1);
        }
    }

    Y_UNIT_TEST_TWIN(NativeTierDDL, UseQueryService) {
        TKikimrRunner kikimr(TierSqlSettings(true, true));
        EnableTiers(kikimr);
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableRowTableZstdCompression(true);
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();
        const auto execute = [&](const TString& sql) -> NYdb::TStatus {
            if (UseQueryService) {
                return queryClient.ExecuteQuery(sql, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            }
            return session.ExecuteSchemeQuery(sql).ExtractValueSync();
        };

        AssertSuccess(execute("CREATE TABLE T (Key Uint64, PRIMARY KEY (Key));"));
        AssertSuccess(execute(R"sql(
            ALTER TABLE `/Root/T` ADD TIER `cold-tier` (
                DATA = "rot", COMPRESSION = "zstd", COMPRESSION_LEVEL = 0,
                CACHE_MODE = "regular", KEY_INDEX_IN_DESCRIPTOR = false,
                GROUP_INDEXES_IN_DESCRIPTOR = true
            );
        )sql"));
        const auto initial = DescribeConfig(kikimr);
        const auto& cold = FindTier(initial, "cold-tier");
        UNIT_ASSERT(cold.HasColumnCodecLevel() && cold.GetColumnCodecLevel() == 0);
        UNIT_ASSERT(cold.GetColumnCacheMode() == NKikimrSchemeOp::ColumnCacheModeRegular);
        UNIT_ASSERT(!cold.GetKeyIndexInDescriptor() && cold.GetGroupIndexesInDescriptor());

        AssertSuccess(execute(R"sql(
            ALTER TABLE T
                ADD TIER archive (),
                ALTER TIER archive SET DATA "rot",
                ALTER TIER `cold-tier` SET COMPRESSION_LEVEL 5,
                ALTER TIER `cold-tier` SET CACHE_MODE "in_memory",
                ALTER TIER `cold-tier` SET GROUP_INDEXES_IN_DESCRIPTOR false,
                ALTER TIER default SET COMPRESSION "lz4";
        )sql"));
        const auto updated = DescribeConfig(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(updated.TiersSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(FindTier(updated, "archive").GetStorageConfig().GetData().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT(DefaultFamily(updated).GetColumnCodec() == NKikimrSchemeOp::ColumnCodecLZ4);
        const auto& stored = FindTier(updated, "cold-tier");
        UNIT_ASSERT_VALUES_EQUAL(stored.GetId(), cold.GetId());
        UNIT_ASSERT_VALUES_EQUAL(stored.GetStorageConfig().GetData().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT_VALUES_EQUAL(stored.GetStorageConfig().GetExternal().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT(stored.GetColumnCodec() == NKikimrSchemeOp::ColumnCodecZSTD);
        UNIT_ASSERT_VALUES_EQUAL(stored.GetColumnCodecLevel(), 5);
        UNIT_ASSERT(stored.GetColumnCacheMode() == NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
        UNIT_ASSERT(!stored.GetKeyIndexInDescriptor() && !stored.GetGroupIndexesInDescriptor());

        for (const auto* sql : {
                "ALTER TABLE T ADD TIER extra (), ALTER TIER default SET CACHE_MODE 'unknown';",
                "ALTER TABLE T ALTER TIER default SET COMPRESSION 'off', ALTER TIER default SET COMPRESSION_LEVEL 5;",
                "ALTER TABLE T ADD TIER extra (), ADD COLUMN Added String;",
                "ALTER TABLE T ADD COLUMN Added String, ADD TIER extra ();",
                "ALTER TABLE T DROP TIER `cold-tier`;"}) {
            const auto rejected = execute(sql);
            UNIT_ASSERT_C(!rejected.IsSuccess(), sql);
            UNIT_ASSERT_VALUES_EQUAL_C(DescribeConfig(kikimr).DebugString(), updated.DebugString(), sql);
        }
        // The rejected mixed statements must leave the column name available as well.
        AssertSuccess(execute("ALTER TABLE T ADD COLUMN Added String;"));
        UNIT_ASSERT(!execute("CREATE TABLE U (Key Uint64, PRIMARY KEY (Key), TIER cold ());").IsSuccess());
        AssertTableMissing(kikimr, "/Root/U");

        AssertSuccess(execute("CREATE TABLE C (Key Uint64 NOT NULL, PRIMARY KEY (Key)) WITH (STORE = COLUMN);"));
        const auto columnTable = execute("ALTER TABLE C ADD TIER cold ();");
        UNIT_ASSERT(!columnTable.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(columnTable.GetIssues().ToString(), "TIER");
    }

    Y_UNIT_TEST(PublicCreateTablePreservesTiers) {
        TKikimrRunner kikimr(TierTestSettings());
        EnableTiers(kikimr);
        auto request = PublicCreateRequest("/Root/T");
        auto* hot = request.add_tiers();
        hot->set_name("default");
        hot->mutable_data()->set_media("ssd");
        hot->set_compression(Ydb::Table::Tier::COMPRESSION_NONE);
        hot->set_cache_mode(Ydb::Table::Tier::CACHE_MODE_IN_MEMORY);
        hot->set_key_index_in_descriptor(false);
        hot->set_group_indexes_in_descriptor(false);
        auto* cold = request.add_tiers();
        cold->set_name("cold");
        cold->mutable_data()->set_media("rot");
        cold->set_compression(Ydb::Table::Tier::COMPRESSION_LZ4);
        cold->set_cache_mode(Ydb::Table::Tier::CACHE_MODE_REGULAR);
        cold->set_key_index_in_descriptor(false);
        cold->set_group_indexes_in_descriptor(false);

        const auto created = TableRpc<Ydb::Table::CreateTableResponse>(kikimr, std::move(request));
        UNIT_ASSERT_VALUES_EQUAL_C(created.operation().status(), Ydb::StatusIds::SUCCESS, created.DebugString());
        const auto config = DescribeConfig(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(config.TiersSize(), 1);
        const auto& storedCold = FindTier(config, "cold");
        UNIT_ASSERT(storedCold.GetId() != 0);
        UNIT_ASSERT(storedCold.GetIsNamedTier());
        UNIT_ASSERT_VALUES_EQUAL(storedCold.GetStorageConfig().GetData().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT_VALUES_EQUAL(storedCold.GetStorageConfig().GetExternal().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT(storedCold.GetColumnCodec() == NKikimrSchemeOp::ColumnCodecLZ4);
        UNIT_ASSERT(storedCold.GetColumnCacheMode() == NKikimrSchemeOp::ColumnCacheModeRegular);
        UNIT_ASSERT(storedCold.HasKeyIndexInDescriptor() && !storedCold.GetKeyIndexInDescriptor());
        UNIT_ASSERT(storedCold.HasGroupIndexesInDescriptor() && !storedCold.GetGroupIndexesInDescriptor());
        const auto& storedHot = DefaultFamily(config);
        UNIT_ASSERT(!storedHot.GetIsNamedTier());
        UNIT_ASSERT_VALUES_EQUAL(storedHot.GetStorageConfig().GetData().GetPreferredPoolKind(), "ssd");
        UNIT_ASSERT(storedHot.GetColumnCodec() == NKikimrSchemeOp::ColumnCodecPlain);
        UNIT_ASSERT(storedHot.GetColumnCacheMode() == NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
        UNIT_ASSERT(!storedHot.GetKeyIndexInDescriptor());
        UNIT_ASSERT(!storedHot.GetGroupIndexesInDescriptor());
    }

    Y_UNIT_TEST(PublicCreateTableRejectsInvalidTiers) {
        TKikimrRunner kikimr(TierTestSettings());
        EnableTiers(kikimr);
        for (const bool emptyName : {true, false}) {
            const TString path = emptyName ? "/Root/EmptyTierName" : "/Root/InvalidTierCompression";
            auto request = PublicCreateRequest(path);
            auto* tier = request.add_tiers();
            if (!emptyName) {
                tier->set_name("cold");
                tier->set_compression(static_cast<Ydb::Table::Tier::Compression>(999));
            }
            const auto response = TableRpc<Ydb::Table::CreateTableResponse>(kikimr, std::move(request));
            UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::BAD_REQUEST,
                response.DebugString());
            UNIT_ASSERT_STRING_CONTAINS(response.DebugString(),
                emptyName ? "Missing tier name" : "Unsupported compression value");
            AssertTableMissing(kikimr, path);
        }
    }

    Y_UNIT_TEST_TWIN(PublicTierCompressionLevelRequiresZstd, DefaultTier) {
        TKikimrRunner kikimr(TierTestSettings());
        EnableTiers(kikimr);
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableRowTableZstdCompression(true);

        using TTier = Ydb::Table::Tier;
        const TString path = "/Root/T";
        const TString name = DefaultTier ? "default" : "cold";
        const auto storedTier = [&](const auto& config) -> const auto& {
            return DefaultTier ? DefaultFamily(config) : FindTier(config, name);
        };
        const auto checkRejected = [](const auto& response) {
            UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::BAD_REQUEST, response.DebugString());
            UNIT_ASSERT_STRING_CONTAINS(response.DebugString(), "COMPRESSION_LEVEL is supported only for ZSTD compression");
        };
        auto create = PublicCreateRequest(path);
        auto* tier = create.add_tiers();
        tier->set_name(name);
        for (auto codec : {TTier::COMPRESSION_LZ4, TTier::COMPRESSION_NONE}) {
            tier->set_compression(codec);
            tier->set_compression_level(codec == TTier::COMPRESSION_LZ4 ? 5 : 0);
            checkRejected(TableRpc<Ydb::Table::CreateTableResponse>(kikimr, create));
            AssertTableMissing(kikimr, path);
        }

        tier->set_compression(TTier::COMPRESSION_ZSTD);
        tier->clear_compression_level();
        const auto created = TableRpc<Ydb::Table::CreateTableResponse>(kikimr, std::move(create));
        UNIT_ASSERT_VALUES_EQUAL_C(created.operation().status(), Ydb::StatusIds::SUCCESS, created.DebugString());

        Ydb::Table::AlterTableRequest alter;
        alter.set_path(path);
        auto* change = alter.add_alter_tiers();
        change->set_name(name);
        change->set_compression_level(5);
        const auto altered = TableRpc<Ydb::Table::AlterTableResponse>(kikimr, alter);
        UNIT_ASSERT_VALUES_EQUAL_C(altered.operation().status(), Ydb::StatusIds::SUCCESS, altered.DebugString());
        const auto before = DescribeConfig(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(storedTier(before).GetColumnCodecLevel(), 5);

        // ALTER can send the level and the codec in separate entries for the same tier.
        auto* codec = alter.add_alter_tiers();
        codec->set_name(name);
        codec->set_compression(TTier::COMPRESSION_LZ4);
        checkRejected(TableRpc<Ydb::Table::AlterTableResponse>(kikimr, alter));
        alter.mutable_alter_tiers()->SwapElements(0, 1);
        checkRejected(TableRpc<Ydb::Table::AlterTableResponse>(kikimr, alter));
        UNIT_ASSERT_VALUES_EQUAL(DescribeConfig(kikimr).DebugString(), before.DebugString());

        alter.mutable_alter_tiers()->RemoveLast();
        const auto switched = TableRpc<Ydb::Table::AlterTableResponse>(kikimr, std::move(alter));
        UNIT_ASSERT_VALUES_EQUAL_C(switched.operation().status(), Ydb::StatusIds::SUCCESS, switched.DebugString());
        const auto after = DescribeConfig(kikimr);
        UNIT_ASSERT(storedTier(after).GetColumnCodec() == NKikimrSchemeOp::ColumnCodecLZ4);
        UNIT_ASSERT(!storedTier(after).HasColumnCodecLevel());
    }

    Y_UNIT_TEST(PublicCreateTableChecksTierFeatureAndStoreType) {
        TKikimrRunner kikimr(TierTestSettings());
        auto& flags = kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags;
        flags.SetEnableDataTiering(false);
        auto disabled = PublicCreateRequest("/Root/DisabledTiers");
        disabled.add_tiers()->set_name("cold");
        const auto rejected = TableRpc<Ydb::Table::CreateTableResponse>(kikimr, std::move(disabled));
        UNIT_ASSERT_C(rejected.operation().status() != Ydb::StatusIds::SUCCESS, rejected.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(rejected.DebugString(), "Data tiering is not enabled");
        AssertTableMissing(kikimr, "/Root/DisabledTiers");

        flags.SetEnableDataTiering(true);
        auto column = PublicCreateRequest("/Root/ColumnWithTiers");
        column.set_store_type(Ydb::Table::STORE_TYPE_COLUMN);
        column.mutable_partitioning_settings()->add_partition_by("Key");
        column.add_tiers()->set_name("cold");
        const auto unsupported = TableRpc<Ydb::Table::CreateTableResponse>(kikimr, std::move(column));
        UNIT_ASSERT_VALUES_EQUAL_C(unsupported.operation().status(), Ydb::StatusIds::BAD_REQUEST,
            unsupported.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(unsupported.DebugString(), "TIER is not supported for column tables");
        AssertTableMissing(kikimr, "/Root/ColumnWithTiers");
    }

    Y_UNIT_TEST(PublicAlterColumnTableRejectsAddColumnAndTierTogether) {
        TKikimrRunner kikimr(TierTestSettings());
        EnableTiers(kikimr);
        const TString path = "/Root/ColumnTable";
        auto create = PublicCreateRequest(path);
        create.set_store_type(Ydb::Table::STORE_TYPE_COLUMN);
        create.mutable_partitioning_settings()->add_partition_by("Key");
        const auto created = TableRpc<Ydb::Table::CreateTableResponse>(kikimr, std::move(create));
        UNIT_ASSERT_VALUES_EQUAL_C(created.operation().status(), Ydb::StatusIds::SUCCESS, created.DebugString());

        Ydb::Table::AlterTableRequest alter;
        alter.set_path(path);
        auto* column = alter.add_add_columns();
        column->set_name("Value");
        column->mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UINT64);
        alter.add_add_tiers()->set_name("cold");
        const auto rejected = TableRpc<Ydb::Table::AlterTableResponse>(kikimr, std::move(alter));
        UNIT_ASSERT_VALUES_EQUAL_C(rejected.operation().status(), Ydb::StatusIds::SCHEME_ERROR, rejected.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(rejected.DebugString(), "TIER is not supported for column tables");

        const auto described = kikimr.GetTestClient().Ls(path);
        const auto& schema = described->Record.GetPathDescription().GetColumnTableDescription().GetSchema();
        UNIT_ASSERT_VALUES_EQUAL_C(schema.ColumnsSize(), 1, described->Record.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(0).GetName(), "Key");
    }

    Y_UNIT_TEST(PublicAlterTableAddsTierAndPreservesOmittedSettings) {
        TKikimrRunner kikimr(TierTestSettings());
        EnableTiers(kikimr);
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableRowTableZstdCompression(true);
        const auto created = TableRpc<Ydb::Table::CreateTableResponse>(kikimr, PublicCreateRequest("/Root/T"));
        UNIT_ASSERT_VALUES_EQUAL_C(created.operation().status(), Ydb::StatusIds::SUCCESS, created.DebugString());

        Ydb::Table::AlterTableRequest add;
        add.set_path("/Root/T");
        auto* tier = add.add_add_tiers();
        tier->set_name("cold");
        tier->mutable_data()->set_media("rot");
        tier->set_compression(Ydb::Table::Tier::COMPRESSION_ZSTD);
        tier->set_compression_level(0);
        tier->set_key_index_in_descriptor(false);
        const auto added = TableRpc<Ydb::Table::AlterTableResponse>(kikimr, std::move(add));
        UNIT_ASSERT_VALUES_EQUAL_C(added.operation().status(), Ydb::StatusIds::SUCCESS, added.DebugString());

        const auto initial = DescribeConfig(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(initial.TiersSize(), 1);
        const auto& cold = FindTier(initial, "cold");
        UNIT_ASSERT(cold.GetId() != 0 && cold.GetIsNamedTier());
        UNIT_ASSERT(cold.HasKeyIndexInDescriptor() && !cold.GetKeyIndexInDescriptor());
        UNIT_ASSERT(cold.GetGroupIndexesInDescriptor());
        const auto& policy = initial.GetCompactionPolicy();
        UNIT_ASSERT(policy.GenerationSize() > 0);
        UNIT_ASSERT_VALUES_EQUAL(policy.GetGeneration(policy.GenerationSize() - 1).GetTierId(), cold.GetId());

        Ydb::Table::AlterTableRequest alter;
        alter.set_path("/Root/T");
        auto* change = alter.add_alter_tiers();
        change->set_name("cold");
        change->set_cache_mode(Ydb::Table::Tier::CACHE_MODE_IN_MEMORY);
        change->set_group_indexes_in_descriptor(false);
        const auto altered = TableRpc<Ydb::Table::AlterTableResponse>(kikimr, std::move(alter));
        UNIT_ASSERT_VALUES_EQUAL_C(altered.operation().status(), Ydb::StatusIds::SUCCESS, altered.DebugString());

        const auto updated = DescribeConfig(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(updated.TiersSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(updated.GetCompactionPolicy().GenerationSize(), policy.GenerationSize());
        const auto& stored = FindTier(updated, "cold");
        UNIT_ASSERT_VALUES_EQUAL(stored.GetId(), cold.GetId());
        UNIT_ASSERT(stored.GetColumnCacheMode() == NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
        UNIT_ASSERT(stored.HasKeyIndexInDescriptor() && !stored.GetKeyIndexInDescriptor());
        UNIT_ASSERT(stored.HasGroupIndexesInDescriptor() && !stored.GetGroupIndexesInDescriptor());
        UNIT_ASSERT(stored.GetColumnCodec() == NKikimrSchemeOp::ColumnCodecZSTD);
        UNIT_ASSERT(stored.HasColumnCodecLevel());
        UNIT_ASSERT_VALUES_EQUAL(stored.GetColumnCodecLevel(), 0);
        UNIT_ASSERT_VALUES_EQUAL(stored.GetStorageConfig().GetData().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT_VALUES_EQUAL(stored.GetStorageConfig().GetExternal().GetPreferredPoolKind(), "rot");

        Ydb::Table::AlterTableRequest addColumn;
        addColumn.set_path("/Root/T");
        auto* column = addColumn.add_add_columns();
        column->set_name("Value");
        column->mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UINT64);
        const auto columnAdded = TableRpc<Ydb::Table::AlterTableResponse>(kikimr, std::move(addColumn));
        UNIT_ASSERT_VALUES_EQUAL_C(columnAdded.operation().status(), Ydb::StatusIds::SUCCESS, columnAdded.DebugString());
        const auto afterColumn = DescribeConfig(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(FindTier(afterColumn, "cold").DebugString(), stored.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(afterColumn.GetCompactionPolicy().GenerationSize(), policy.GenerationSize());
    }

    Y_UNIT_TEST(PublicAlterTableChecksTierFeatureFlags) {
        TKikimrRunner kikimr(TierTestSettings());
        auto& flags = kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags;
        flags.SetEnableDataTiering(false);
        flags.SetEnableTableCacheModes(false);
        const auto created = TableRpc<Ydb::Table::CreateTableResponse>(kikimr, PublicCreateRequest("/Root/T"));
        UNIT_ASSERT_VALUES_EQUAL_C(created.operation().status(), Ydb::StatusIds::SUCCESS, created.DebugString());

        Ydb::Table::AlterTableRequest add;
        add.set_path("/Root/T");
        add.add_add_tiers()->set_name("cold");
        const auto disabled = TableRpc<Ydb::Table::AlterTableResponse>(kikimr, add);
        UNIT_ASSERT_C(disabled.operation().status() != Ydb::StatusIds::SUCCESS, disabled.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(disabled.DebugString(), "Data tiering is not enabled");
        UNIT_ASSERT_VALUES_EQUAL(DescribeConfig(kikimr).TiersSize(), 0);

        flags.SetEnableDataTiering(true);
        const auto added = TableRpc<Ydb::Table::AlterTableResponse>(kikimr, std::move(add));
        UNIT_ASSERT_VALUES_EQUAL_C(added.operation().status(), Ydb::StatusIds::SUCCESS, added.DebugString());
        const auto before = DescribeConfig(kikimr);

        // Explicitly setting the default cache mode still requires the cache mode feature.
        Ydb::Table::AlterTableRequest alter;
        alter.set_path("/Root/T");
        auto* change = alter.add_alter_tiers();
        change->set_name("cold");
        change->set_cache_mode(Ydb::Table::Tier::CACHE_MODE_REGULAR);
        const auto rejected = TableRpc<Ydb::Table::AlterTableResponse>(kikimr, std::move(alter));
        UNIT_ASSERT_VALUES_EQUAL_C(rejected.operation().status(), Ydb::StatusIds::BAD_REQUEST, rejected.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(rejected.DebugString(), "cache_mode");
        UNIT_ASSERT_VALUES_EQUAL(DescribeConfig(kikimr).DebugString(), before.DebugString());
    }
}

} // namespace NKikimr::NKqp
