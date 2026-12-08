#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/grpc_services/service_table.h>

namespace NKikimr::NKqp {

namespace {

using namespace NYdb;
using namespace NYdb::NTable;

TKikimrSettings TierTestSettings() {
    TKikimrSettings settings;
    settings.SetWithSampleTables(false);
    settings.SetStoragePools({{"ssd", "/Root:ssd"}, {"rot", "/Root:rot"}});
    return settings;
}

void EnableTiers(TKikimrRunner& kikimr) {
    auto& flags = kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags;
    flags.SetEnableDataTiering(true);
    flags.SetEnableTableCacheModes(true);
}

void AssertSuccess(const TStatus& result) {
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
}

void AssertFailure(const TStatus& result, const TString& issue = {}) {
    UNIT_ASSERT_C(!result.IsSuccess(), "Unexpectedly successful schema operation");
    if (issue) {
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), issue, result.GetIssues().ToString());
    }
}

NKikimrSchemeOp::TPartitionConfig DescribeConfig(TKikimrRunner& kikimr, const TString& path = "/Root/T") {
    const auto result = kikimr.GetTestClient().Ls(path);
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

template<bool UseQueryService>
struct TSchemeTestEnv {
    TKikimrRunner& Kikimr;
    TTableClient TableClient{Kikimr.GetTableClient()};
    TSession Session{TableClient.CreateSession().GetValueSync().GetSession()};
    NYdb::NQuery::TQueryClient QueryClient{Kikimr.GetQueryClient()};

    explicit TSchemeTestEnv(TKikimrRunner& kikimr)
        : Kikimr(kikimr)
    { }

    TStatus Execute(const TString& query) {
        if constexpr (UseQueryService) {
            return QueryClient.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        } else {
            return Session.ExecuteSchemeQuery(query).ExtractValueSync();
        }
    }

    NKikimrSchemeOp::TPartitionConfig Describe() {
        return DescribeConfig(Kikimr);
    }
};

} // namespace

Y_UNIT_TEST_SUITE(KqpSchemeTiers) {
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

    Y_UNIT_TEST(PublicAlterColumnTableRejectsAbsoluteCoolingAndPreservesTtl) {
        TKikimrRunner kikimr(TierTestSettings());
        EnableTiers(kikimr);
        const TString path = "/Root/ColumnTable";
        constexpr auto unit = Ydb::Table::ValueSinceUnixEpochModeSettings::UNIT_SECONDS;
        auto create = PublicCreateRequest(path);
        create.set_store_type(Ydb::Table::STORE_TYPE_COLUMN);
        create.mutable_partitioning_settings()->add_partition_by("Key");
        auto* ttl = create.mutable_ttl_settings()->mutable_value_since_unix_epoch();
        ttl->set_column_name("Key");
        ttl->set_column_unit(unit);
        ttl->set_expire_after_seconds(TDuration::Days(1).Seconds());
        const auto created = TableRpc<Ydb::Table::CreateTableResponse>(kikimr, std::move(create));
        UNIT_ASSERT_VALUES_EQUAL_C(created.operation().status(), Ydb::StatusIds::SUCCESS, created.DebugString());

        const auto before = kikimr.GetTestClient().Ls(path);
        const auto& originalTtl = before->Record.GetPathDescription().GetColumnTableDescription().GetTtlSettings();
        UNIT_ASSERT_C(originalTtl.HasEnabled(), before->Record.DebugString());

        for (bool withDelete : {false, true}) {
            Ydb::Table::AlterTableRequest alter;
            alter.set_path(path);
            auto* policy = alter.mutable_set_ttl_settings()->mutable_tiered_ttl();
            auto* move = policy->add_tiers();
            move->mutable_move_to_tier()->set_tier_name("cold");
            auto* ranges = move->mutable_absolute_time_ranges();
            ranges->set_column_name("Key");
            ranges->set_column_unit(unit);
            ranges->add_ranges()->set_from_micros(1'000'000);
            if (withDelete) {
                auto* rule = policy->add_tiers();
                rule->mutable_delete_();
                auto* expiry = rule->mutable_value_since_unix_epoch();
                expiry->set_column_name("Key");
                expiry->set_column_unit(unit);
                expiry->set_expire_after_seconds(TDuration::Days(2).Seconds());
            }

            const auto rejected = TableRpc<Ydb::Table::AlterTableResponse>(kikimr, std::move(alter));
            UNIT_ASSERT_VALUES_EQUAL_C(rejected.operation().status(), Ydb::StatusIds::SCHEME_ERROR, rejected.DebugString());
            UNIT_ASSERT_STRING_CONTAINS(rejected.DebugString(), "TIER is not supported for column tables");
            const auto after = kikimr.GetTestClient().Ls(path);
            const auto& storedTtl = after->Record.GetPathDescription().GetColumnTableDescription().GetTtlSettings();
            UNIT_ASSERT_VALUES_EQUAL(storedTtl.DebugString(), originalTtl.DebugString());
        }
    }

    Y_UNIT_TEST_TWIN(CreateReplaceAndResetCoolingPolicy, UseQueryService) {
        TKikimrRunner kikimr(TierTestSettings());
        EnableTiers(kikimr);
        TSchemeTestEnv<UseQueryService> env(kikimr);

        AssertSuccess(env.Execute(R"sql(
            CREATE TABLE T (
                Key Uint64 NOT NULL, CreatedAt Timestamp, PRIMARY KEY (Key),
                TIER cold (), TIER archive ()
            ) WITH (TTL = Interval("P1D") TO cold ON CreatedAt);
        )sql"));
        const auto initial = env.Describe();
        const auto& relative = initial.GetTieringPolicy();
        UNIT_ASSERT_VALUES_EQUAL(relative.RulesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(relative.GetRules(0).GetTierId(), FindTier(initial, "cold").GetId());
        UNIT_ASSERT_VALUES_EQUAL(relative.GetRules(0).RangesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(relative.GetRules(0).GetRanges(0).GetTo().GetRelativeOffsetUs(),
            TDuration::Days(1).MicroSeconds());

        AssertFailure(env.Execute(R"sql(
            ALTER TABLE T SET (TTL = Interval("PT1.5S") TO cold ON CreatedAt);
        )sql"), "whole number of seconds");
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().GetTieringPolicy().DebugString(), relative.DebugString());

        AssertSuccess(env.Execute(R"sql(
            ALTER TABLE T SET (TTL =
                RANGE(Date("1970-01-02"), Date("1970-01-05")) TO archive ON CreatedAt,
                RANGE(Date("1970-01-04"), Date("1970-01-06")) TO archive ON CreatedAt,
                Interval("P30D") DELETE ON CreatedAt);
        )sql"));
        const auto beforeReset = kikimr.GetTestClient().Ls("/Root/T");
        const auto& table = beforeReset->Record.GetPathDescription().GetTable();
        const auto& absolute = table.GetPartitionConfig().GetTieringPolicy();
        UNIT_ASSERT_VALUES_EQUAL(absolute.GetColumnTag(), relative.GetColumnTag());
        UNIT_ASSERT_VALUES_EQUAL(absolute.RulesSize(), 1);
        const auto& rule = absolute.GetRules(0);
        UNIT_ASSERT_VALUES_EQUAL(rule.GetTierId(), FindTier(initial, "archive").GetId());
        UNIT_ASSERT_VALUES_EQUAL(rule.RangesSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(rule.GetRanges(0).GetFrom().GetAbsoluteMicros(), TDuration::Days(1).MicroSeconds());
        UNIT_ASSERT_VALUES_EQUAL(rule.GetRanges(0).GetTo().GetAbsoluteMicros(), TDuration::Days(4).MicroSeconds());
        UNIT_ASSERT_VALUES_EQUAL(rule.GetRanges(1).GetFrom().GetAbsoluteMicros(), TDuration::Days(3).MicroSeconds());
        UNIT_ASSERT_VALUES_EQUAL(rule.GetRanges(1).GetTo().GetAbsoluteMicros(), TDuration::Days(5).MicroSeconds());
        const auto& ttl = table.GetTTLSettings().GetEnabled();
        UNIT_ASSERT_VALUES_EQUAL(ttl.GetColumnName(), "CreatedAt");
        UNIT_ASSERT_VALUES_EQUAL(ttl.TiersSize(), 1);
        UNIT_ASSERT(ttl.GetTiers(0).HasDelete());
        UNIT_ASSERT_VALUES_EQUAL(ttl.GetTiers(0).GetApplyAfterSeconds(), TDuration::Days(30).Seconds());

        AssertFailure(env.Execute(R"sql(
            ALTER TABLE T SET (TTL =
                RANGE(Date("1970-01-02"), Date("1970-01-05")) TO cold ON CreatedAt,
                RANGE(Date("1970-01-04"), Date("1970-01-06")) TO archive ON CreatedAt);
        )sql"), "overlap");
        AssertFailure(env.Execute("ALTER TABLE T RESET (TTL);"), "Cannot reset an active tiering policy");
        const auto afterReset = kikimr.GetTestClient().Ls("/Root/T");
        const auto& stored = afterReset->Record.GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(stored.GetPartitionConfig().GetTieringPolicy().DebugString(), absolute.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(stored.GetTTLSettings().DebugString(), table.GetTTLSettings().DebugString());
    }

    Y_UNIT_TEST_TWIN(CreateAddAndAlterPreserveSettings, UseQueryService) {
        TKikimrRunner kikimr(TierTestSettings());
        EnableTiers(kikimr);
        TSchemeTestEnv<UseQueryService> env(kikimr);

        AssertSuccess(env.Execute(R"sql(
            CREATE TABLE T (
                Key Uint64 NOT NULL,
                Value String,
                PRIMARY KEY (Key),
                TIER default (DATA = "ssd", COMPRESSION = "off", CACHE_MODE = "in_memory"),
                TIER cold (DATA = "rot", COMPRESSION = "lz4", CACHE_MODE = "regular")
            );
        )sql"));

        const auto initial = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL(initial.TiersSize(), 1);
        const auto& cold = FindTier(initial, "cold");
        const ui32 coldId = cold.GetId();
        UNIT_ASSERT(coldId != 0);
        UNIT_ASSERT(cold.GetIsNamedTier());
        UNIT_ASSERT_VALUES_EQUAL(cold.GetStorageConfig().GetData().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT_VALUES_EQUAL(cold.GetStorageConfig().GetExternal().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT(cold.GetColumnCodec() == NKikimrSchemeOp::ColumnCodecLZ4);
        UNIT_ASSERT(cold.GetColumnCacheMode() == NKikimrSchemeOp::ColumnCacheModeRegular);
        UNIT_ASSERT(cold.GetKeyIndexInDescriptor());
        UNIT_ASSERT(cold.GetGroupIndexesInDescriptor());
        const auto& family = DefaultFamily(initial);
        UNIT_ASSERT(!family.GetIsNamedTier());
        UNIT_ASSERT_VALUES_EQUAL(family.GetStorageConfig().GetData().GetPreferredPoolKind(), "ssd");
        UNIT_ASSERT(family.GetColumnCacheMode() == NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
        UNIT_ASSERT(!family.GetKeyIndexInDescriptor());
        UNIT_ASSERT(!family.GetGroupIndexesInDescriptor());
        const auto initialGenerationCount = initial.GetCompactionPolicy().GenerationSize();

        AssertSuccess(env.Execute(R"sql(
            ALTER TABLE T ADD TIER archive (DATA = "rot");
        )sql"));
        const auto added = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL(added.TiersSize(), 2);
        const ui32 archiveId = FindTier(added, "archive").GetId();
        UNIT_ASSERT(archiveId != 0 && archiveId != coldId);
        UNIT_ASSERT_VALUES_EQUAL(added.GetCompactionPolicy().GenerationSize(), initialGenerationCount + 1);

        // A tier-only ALTER must reach SchemeShard. Multiple changes for one name
        // are combined, and omitted data/cache settings retain their values.
        AssertSuccess(env.Execute(R"sql(
            ALTER TABLE T
                ALTER TIER cold SET COMPRESSION "off",
                ALTER TIER cold SET CACHE_MODE "in_memory";
        )sql"));
        const auto altered = env.Describe();
        const auto& alteredCold = FindTier(altered, "cold");
        UNIT_ASSERT_VALUES_EQUAL(alteredCold.GetId(), coldId);
        UNIT_ASSERT_VALUES_EQUAL(alteredCold.GetStorageConfig().GetData().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT_VALUES_EQUAL(alteredCold.GetStorageConfig().GetExternal().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT(alteredCold.GetColumnCodec() == NKikimrSchemeOp::ColumnCodecPlain);
        UNIT_ASSERT(alteredCold.GetColumnCacheMode() == NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
        UNIT_ASSERT_VALUES_EQUAL(FindTier(altered, "archive").GetId(), archiveId);

        AssertSuccess(env.Execute(R"sql(
            ALTER TABLE T ADD COLUMN Added String;
        )sql"));
        const auto afterColumn = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL(afterColumn.TiersSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(FindTier(afterColumn, "cold").DebugString(), alteredCold.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(FindTier(afterColumn, "archive").GetId(), archiveId);
        UNIT_ASSERT_VALUES_EQUAL(afterColumn.GetCompactionPolicy().GenerationSize(),
            altered.GetCompactionPolicy().GenerationSize());

        const auto data = env.Session.ExecuteDataQuery(R"sql(
            UPSERT INTO T (Key, Value, Added) VALUES (1u, "value", "added");
            SELECT Key, Value, Added FROM T;
        )sql", TTxControl::BeginTx().CommitTx()).GetValueSync();
        AssertSuccess(data);
        CompareYson(R"([[1u;["value"];["added"]]])", FormatResultSetYson(data.GetResultSet(0)));
    }

    Y_UNIT_TEST_TWIN(DefaultTierAliasesDefaultFamily, UseQueryService) {
        TKikimrRunner kikimr(TierTestSettings());
        EnableTiers(kikimr);
        TSchemeTestEnv<UseQueryService> env(kikimr);

        AssertSuccess(env.Execute(R"sql(
            CREATE TABLE T (
                Key Uint64 NOT NULL,
                Value String FAMILY extra,
                PRIMARY KEY (Key),
                FAMILY default (COMPRESSION = "lz4"),
                FAMILY extra (),
                TIER default (COMPRESSION = "lz4"),
                TIER cold ()
            );
        )sql"));
        const auto initial = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL(initial.TiersSize(), 1);
        UNIT_ASSERT(DefaultFamily(initial).GetColumnCodec() == NKikimrSchemeOp::ColumnCodecLZ4);
        const ui32 coldId = FindTier(initial, "cold").GetId();
        for (const auto& family : initial.GetColumnFamilies()) {
            UNIT_ASSERT_C(family.GetId() != coldId, "A named tier reused a column family ID");
        }

        AssertSuccess(env.Execute(R"sql(
            ALTER TABLE T
                ALTER FAMILY default SET COMPRESSION "off",
                ALTER TIER default SET COMPRESSION "off";
        )sql"));
        const auto beforeRejected = env.Describe();
        UNIT_ASSERT(DefaultFamily(beforeRejected).GetColumnCodec() == NKikimrSchemeOp::ColumnCodecPlain);
        AssertFailure(env.Execute(R"sql(
            ALTER TABLE T
                ALTER FAMILY default SET COMPRESSION "off",
                ALTER TIER default SET COMPRESSION "lz4";
        )sql"));
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().DebugString(), beforeRejected.DebugString());
        AssertFailure(env.Execute(R"sql(
            CREATE TABLE ConflictingDefault (
                Key Uint64, PRIMARY KEY (Key),
                FAMILY default (COMPRESSION = "off"),
                TIER default (COMPRESSION = "lz4")
            );
        )sql"));
    }

    Y_UNIT_TEST_TWIN(FeatureFlagsAreCheckedForCreateAndAlter, UseQueryService) {
        TKikimrRunner kikimr(TierTestSettings());
        auto& flags = kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags;
        flags.SetEnableDataTiering(false);
        TSchemeTestEnv<UseQueryService> env(kikimr);

        AssertFailure(env.Execute(R"sql(
            CREATE TABLE Disabled (Key Uint64, PRIMARY KEY (Key), TIER cold ());
        )sql"), "Data tiering is not enabled");
        AssertSuccess(env.Execute(R"sql(
            CREATE TABLE T (Key Uint64, PRIMARY KEY (Key));
        )sql"));
        AssertFailure(env.Execute(R"sql(
            ALTER TABLE T ADD TIER cold ();
        )sql"), "Data tiering is not enabled");

        flags.SetEnableDataTiering(true);
        flags.SetEnableTableCacheModes(false);
        // Omitting CACHE_MODE must not be interpreted as explicitly setting its default.
        AssertSuccess(env.Execute(R"sql(
            ALTER TABLE T ADD TIER cold ();
        )sql"));
        const auto before = env.Describe();
        AssertFailure(env.Execute(R"sql(
            ALTER TABLE T ALTER TIER cold SET CACHE_MODE "regular";
        )sql"), "cache_mode");
        AssertFailure(env.Execute(R"sql(
            CREATE TABLE CacheDisabled (Key Uint64, PRIMARY KEY (Key),
                TIER cold (CACHE_MODE = "in_memory"));
        )sql"), "cache_mode");
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().DebugString(), before.DebugString());

        flags.SetEnableRowTableZstdCompression(false);
        AssertFailure(env.Execute(R"sql(
            ALTER TABLE T ALTER TIER cold SET COMPRESSION "zstd";
        )sql"), "ZSTD");
    }

    Y_UNIT_TEST_TWIN(ZstdLevelZeroAndOmittedSettingsArePreserved, UseQueryService) {
        TKikimrRunner kikimr(TierTestSettings());
        EnableTiers(kikimr);
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableRowTableZstdCompression(true);
        TSchemeTestEnv<UseQueryService> env(kikimr);
        AssertSuccess(env.Execute(R"sql(
            CREATE TABLE T (Key Uint64, PRIMARY KEY (Key),
                TIER cold (DATA = "rot", COMPRESSION = "zstd", COMPRESSION_LEVEL = 0));
        )sql"));
        const auto initial = env.Describe();
        const ui32 id = FindTier(initial, "cold").GetId();
        UNIT_ASSERT(FindTier(initial, "cold").HasColumnCodecLevel());
        UNIT_ASSERT_VALUES_EQUAL(FindTier(initial, "cold").GetColumnCodecLevel(), 0);
        AssertSuccess(env.Execute(R"sql(
            ALTER TABLE T ALTER TIER cold SET CACHE_MODE "in_memory";
        )sql"));
        const auto cacheChanged = env.Describe();
        const auto& cold = FindTier(cacheChanged, "cold");
        UNIT_ASSERT_VALUES_EQUAL(cold.GetId(), id);
        UNIT_ASSERT(cold.GetColumnCodec() == NKikimrSchemeOp::ColumnCodecZSTD);
        UNIT_ASSERT(cold.HasColumnCodecLevel());
        UNIT_ASSERT_VALUES_EQUAL(cold.GetColumnCodecLevel(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cold.GetStorageConfig().GetData().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT_VALUES_EQUAL(cold.GetStorageConfig().GetExternal().GetPreferredPoolKind(), "rot");

        AssertSuccess(env.Execute(R"sql(
            ALTER TABLE T ALTER TIER cold SET COMPRESSION_LEVEL 5;
        )sql"));
        UNIT_ASSERT_VALUES_EQUAL(FindTier(env.Describe(), "cold").GetColumnCodecLevel(), 5);
        AssertSuccess(env.Execute(R"sql(
            ALTER TABLE T ALTER TIER cold SET COMPRESSION "lz4";
        )sql"));
        const auto cleared = env.Describe();
        UNIT_ASSERT(!FindTier(cleared, "cold").HasColumnCodecLevel());
        UNIT_ASSERT(FindTier(cleared, "cold").GetColumnCacheMode() == NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
    }

    Y_UNIT_TEST_TWIN(RejectedSettingsDoNotChangeTheTier, UseQueryService) {
        TKikimrRunner kikimr(TierTestSettings());
        EnableTiers(kikimr);
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableRowTableZstdCompression(true);
        TSchemeTestEnv<UseQueryService> env(kikimr);
        AssertSuccess(env.Execute(R"sql(
            CREATE TABLE T (Key Uint64, PRIMARY KEY (Key), TIER cold (COMPRESSION = "lz4"));
        )sql"));
        const auto before = env.Describe();
        for (const auto* query : {
                "ALTER TABLE T ALTER TIER cold SET COMPRESSION \"unknown\";",
                "ALTER TABLE T ALTER TIER cold SET COMPRESSION_LEVEL 1;",
                "ALTER TABLE T ALTER TIER cold SET CACHE_MODE \"unknown\";",
                "ALTER TABLE T ALTER TIER cold SET DATA \"unknown-storage-pool\";",
                "ALTER TABLE T ALTER TIER cold SET NAME \"renamed\";"}) {
            AssertFailure(env.Execute(query));
            UNIT_ASSERT_VALUES_EQUAL(env.Describe().DebugString(), before.DebugString());
        }
        AssertFailure(env.Execute(R"sql(
            CREATE TABLE Duplicates (Key Uint64, PRIMARY KEY (Key), TIER cold (), TIER cold ());
        )sql"));
    }

    Y_UNIT_TEST_TWIN(NamedTierLimitExcludesDefault, UseQueryService) {
        TKikimrRunner kikimr(TierTestSettings());
        EnableTiers(kikimr);
        TSchemeTestEnv<UseQueryService> env(kikimr);
        TStringBuilder create;
        create << "CREATE TABLE T (Key Uint64, PRIMARY KEY (Key), TIER default ()";
        for (ui32 i = 0; i < 36; ++i) {
            create << ", TIER cold" << i << " ()";
        }
        create << ");";
        AssertSuccess(env.Execute(create));
        const auto before = env.Describe();
        UNIT_ASSERT_VALUES_EQUAL(before.TiersSize(), 36);
        AssertFailure(env.Execute(
            "ALTER TABLE T ADD TIER overflow ();"), "Too many tiers");
        UNIT_ASSERT_VALUES_EQUAL(env.Describe().DebugString(), before.DebugString());
    }

    Y_UNIT_TEST_TWIN(ColumnTablesAndTableStoresRejectTiers, UseQueryService) {
        TKikimrRunner kikimr(TierTestSettings());
        EnableTiers(kikimr);
        TSchemeTestEnv<UseQueryService> env(kikimr);
        AssertFailure(env.Execute(R"sql(
            CREATE TABLE ColumnWithTier (
                Key Uint64 NOT NULL, PRIMARY KEY (Key), TIER cold ()
            ) WITH (STORE = COLUMN);
        )sql"), "TIER");
        AssertFailure(env.Execute(R"sql(
            CREATE TABLESTORE StoreWithTier (
                Key Uint64 NOT NULL, PRIMARY KEY (Key), TIER cold ()
            ) WITH (STORE = COLUMN);
        )sql"), "TIER");
        AssertSuccess(env.Execute(R"sql(
            CREATE TABLE ColumnTable (Key Uint64 NOT NULL, PRIMARY KEY (Key))
            WITH (STORE = COLUMN);
        )sql"));
        AssertFailure(env.Execute(
            "ALTER TABLE ColumnTable ADD TIER cold ();"), "TIER");
    }
}

} // namespace NKikimr::NKqp
