#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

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

template<bool UseQueryService>
TStatus ExecuteScheme(NYdb::NQuery::TQueryClient& queryClient, TSession& session, const TString& query) {
    if constexpr (UseQueryService) {
        return queryClient.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    } else {
        return session.ExecuteSchemeQuery(query).ExtractValueSync();
    }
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

} // namespace

Y_UNIT_TEST_SUITE(KqpSchemeTiers) {
    Y_UNIT_TEST_TWIN(CreateAddAndAlterPreserveSettings, UseQueryService) {
        TKikimrRunner kikimr(TierTestSettings());
        EnableTiers(kikimr);
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        AssertSuccess(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            CREATE TABLE T (
                Key Uint64 NOT NULL,
                Value String,
                PRIMARY KEY (Key),
                TIER default (DATA = "ssd", COMPRESSION = "off", CACHE_MODE = "in_memory"),
                TIER cold (DATA = "rot", COMPRESSION = "lz4", CACHE_MODE = "regular")
            );
        )sql"));

        const auto initial = DescribeConfig(kikimr);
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

        AssertSuccess(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            ALTER TABLE T ADD TIER archive (DATA = "rot");
        )sql"));
        const auto added = DescribeConfig(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(added.TiersSize(), 2);
        const ui32 archiveId = FindTier(added, "archive").GetId();
        UNIT_ASSERT(archiveId != 0 && archiveId != coldId);
        UNIT_ASSERT_VALUES_EQUAL(added.GetCompactionPolicy().GenerationSize(), initialGenerationCount + 1);

        // A tier-only ALTER must reach SchemeShard. Multiple changes for one name
        // are combined, and omitted data/cache settings retain their values.
        AssertSuccess(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            ALTER TABLE T
                ALTER TIER cold SET COMPRESSION "off",
                ALTER TIER cold SET CACHE_MODE "in_memory";
        )sql"));
        const auto altered = DescribeConfig(kikimr);
        const auto& alteredCold = FindTier(altered, "cold");
        UNIT_ASSERT_VALUES_EQUAL(alteredCold.GetId(), coldId);
        UNIT_ASSERT_VALUES_EQUAL(alteredCold.GetStorageConfig().GetData().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT_VALUES_EQUAL(alteredCold.GetStorageConfig().GetExternal().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT(alteredCold.GetColumnCodec() == NKikimrSchemeOp::ColumnCodecPlain);
        UNIT_ASSERT(alteredCold.GetColumnCacheMode() == NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
        UNIT_ASSERT_VALUES_EQUAL(FindTier(altered, "archive").GetId(), archiveId);

        AssertSuccess(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            ALTER TABLE T ADD COLUMN Added String;
        )sql"));
        const auto afterColumn = DescribeConfig(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(afterColumn.TiersSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(FindTier(afterColumn, "cold").DebugString(), alteredCold.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(FindTier(afterColumn, "archive").GetId(), archiveId);
        UNIT_ASSERT_VALUES_EQUAL(afterColumn.GetCompactionPolicy().GenerationSize(),
            altered.GetCompactionPolicy().GenerationSize());

        const auto data = session.ExecuteDataQuery(R"sql(
            UPSERT INTO T (Key, Value, Added) VALUES (1u, "value", "added");
            SELECT Key, Value, Added FROM T;
        )sql", TTxControl::BeginTx().CommitTx()).GetValueSync();
        AssertSuccess(data);
        CompareYson(R"([[1u;["value"];["added"]]])", FormatResultSetYson(data.GetResultSet(0)));
    }

    Y_UNIT_TEST_TWIN(DefaultTierAliasesDefaultFamily, UseQueryService) {
        TKikimrRunner kikimr(TierTestSettings());
        EnableTiers(kikimr);
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        AssertSuccess(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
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
        const auto initial = DescribeConfig(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(initial.TiersSize(), 1);
        UNIT_ASSERT(DefaultFamily(initial).GetColumnCodec() == NKikimrSchemeOp::ColumnCodecLZ4);
        const ui32 coldId = FindTier(initial, "cold").GetId();
        for (const auto& family : initial.GetColumnFamilies()) {
            UNIT_ASSERT_C(family.GetId() != coldId, "A named tier reused a column family ID");
        }

        AssertSuccess(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            ALTER TABLE T
                ALTER FAMILY default SET COMPRESSION "off",
                ALTER TIER default SET COMPRESSION "off";
        )sql"));
        const auto beforeRejected = DescribeConfig(kikimr);
        UNIT_ASSERT(DefaultFamily(beforeRejected).GetColumnCodec() == NKikimrSchemeOp::ColumnCodecPlain);
        AssertFailure(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            ALTER TABLE T
                ALTER FAMILY default SET COMPRESSION "off",
                ALTER TIER default SET COMPRESSION "lz4";
        )sql"));
        UNIT_ASSERT_VALUES_EQUAL(DescribeConfig(kikimr).DebugString(), beforeRejected.DebugString());
        AssertFailure(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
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
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        AssertFailure(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            CREATE TABLE Disabled (Key Uint64, PRIMARY KEY (Key), TIER cold ());
        )sql"), "Data tiering is not enabled");
        AssertSuccess(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            CREATE TABLE T (Key Uint64, PRIMARY KEY (Key));
        )sql"));
        AssertFailure(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            ALTER TABLE T ADD TIER cold ();
        )sql"), "Data tiering is not enabled");

        flags.SetEnableDataTiering(true);
        flags.SetEnableTableCacheModes(false);
        // Omitting CACHE_MODE must not be interpreted as explicitly setting its default.
        AssertSuccess(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            ALTER TABLE T ADD TIER cold ();
        )sql"));
        const auto before = DescribeConfig(kikimr);
        AssertFailure(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            ALTER TABLE T ALTER TIER cold SET CACHE_MODE "regular";
        )sql"), "cache_mode");
        AssertFailure(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            CREATE TABLE CacheDisabled (Key Uint64, PRIMARY KEY (Key),
                TIER cold (CACHE_MODE = "in_memory"));
        )sql"), "cache_mode");
        UNIT_ASSERT_VALUES_EQUAL(DescribeConfig(kikimr).DebugString(), before.DebugString());

        flags.SetEnableRowTableZstdCompression(false);
        AssertFailure(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            ALTER TABLE T ALTER TIER cold SET COMPRESSION "zstd";
        )sql"), "ZSTD");
    }

    Y_UNIT_TEST_TWIN(ZstdLevelZeroAndOmittedSettingsArePreserved, UseQueryService) {
        TKikimrRunner kikimr(TierTestSettings());
        EnableTiers(kikimr);
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableRowTableZstdCompression(true);
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();
        AssertSuccess(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            CREATE TABLE T (Key Uint64, PRIMARY KEY (Key),
                TIER cold (DATA = "rot", COMPRESSION = "zstd", COMPRESSION_LEVEL = 0));
        )sql"));
        const auto initial = DescribeConfig(kikimr);
        const ui32 id = FindTier(initial, "cold").GetId();
        UNIT_ASSERT(FindTier(initial, "cold").HasColumnCodecLevel());
        UNIT_ASSERT_VALUES_EQUAL(FindTier(initial, "cold").GetColumnCodecLevel(), 0);
        AssertSuccess(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            ALTER TABLE T ALTER TIER cold SET CACHE_MODE "in_memory";
        )sql"));
        const auto cacheChanged = DescribeConfig(kikimr);
        const auto& cold = FindTier(cacheChanged, "cold");
        UNIT_ASSERT_VALUES_EQUAL(cold.GetId(), id);
        UNIT_ASSERT(cold.GetColumnCodec() == NKikimrSchemeOp::ColumnCodecZSTD);
        UNIT_ASSERT(cold.HasColumnCodecLevel());
        UNIT_ASSERT_VALUES_EQUAL(cold.GetColumnCodecLevel(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cold.GetStorageConfig().GetData().GetPreferredPoolKind(), "rot");
        UNIT_ASSERT_VALUES_EQUAL(cold.GetStorageConfig().GetExternal().GetPreferredPoolKind(), "rot");

        AssertSuccess(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            ALTER TABLE T ALTER TIER cold SET COMPRESSION_LEVEL 5;
        )sql"));
        UNIT_ASSERT_VALUES_EQUAL(FindTier(DescribeConfig(kikimr), "cold").GetColumnCodecLevel(), 5);
        AssertSuccess(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            ALTER TABLE T ALTER TIER cold SET COMPRESSION "lz4";
        )sql"));
        const auto cleared = DescribeConfig(kikimr);
        UNIT_ASSERT(!FindTier(cleared, "cold").HasColumnCodecLevel());
        UNIT_ASSERT(FindTier(cleared, "cold").GetColumnCacheMode() == NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
    }

    Y_UNIT_TEST_TWIN(RejectedSettingsDoNotChangeTheTier, UseQueryService) {
        TKikimrRunner kikimr(TierTestSettings());
        EnableTiers(kikimr);
        kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableRowTableZstdCompression(true);
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();
        AssertSuccess(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            CREATE TABLE T (Key Uint64, PRIMARY KEY (Key), TIER cold (COMPRESSION = "lz4"));
        )sql"));
        const auto before = DescribeConfig(kikimr);
        for (const auto* query : {
                "ALTER TABLE T ALTER TIER cold SET COMPRESSION \"unknown\";",
                "ALTER TABLE T ALTER TIER cold SET COMPRESSION_LEVEL 1;",
                "ALTER TABLE T ALTER TIER cold SET CACHE_MODE \"unknown\";",
                "ALTER TABLE T ALTER TIER cold SET DATA \"unknown-storage-pool\";",
                "ALTER TABLE T ALTER TIER cold SET NAME \"renamed\";"}) {
            AssertFailure(ExecuteScheme<UseQueryService>(queryClient, session, query));
            UNIT_ASSERT_VALUES_EQUAL(DescribeConfig(kikimr).DebugString(), before.DebugString());
        }
        AssertFailure(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            CREATE TABLE Duplicates (Key Uint64, PRIMARY KEY (Key), TIER cold (), TIER cold ());
        )sql"));
    }

    Y_UNIT_TEST_TWIN(NamedTierLimitExcludesDefault, UseQueryService) {
        TKikimrRunner kikimr(TierTestSettings());
        EnableTiers(kikimr);
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();
        TStringBuilder create;
        create << "CREATE TABLE T (Key Uint64, PRIMARY KEY (Key), TIER default ()";
        for (ui32 i = 0; i < 36; ++i) {
            create << ", TIER cold" << i << " ()";
        }
        create << ");";
        AssertSuccess(ExecuteScheme<UseQueryService>(queryClient, session, create));
        const auto before = DescribeConfig(kikimr);
        UNIT_ASSERT_VALUES_EQUAL(before.TiersSize(), 36);
        AssertFailure(ExecuteScheme<UseQueryService>(queryClient, session,
            "ALTER TABLE T ADD TIER overflow ();"), "Too many tiers");
        UNIT_ASSERT_VALUES_EQUAL(DescribeConfig(kikimr).DebugString(), before.DebugString());
    }

    Y_UNIT_TEST_TWIN(ColumnTablesAndTableStoresRejectTiers, UseQueryService) {
        TKikimrRunner kikimr(TierTestSettings());
        EnableTiers(kikimr);
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();
        AssertFailure(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            CREATE TABLE ColumnWithTier (
                Key Uint64 NOT NULL, PRIMARY KEY (Key), TIER cold ()
            ) WITH (STORE = COLUMN);
        )sql"), "TIER");
        AssertFailure(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            CREATE TABLESTORE StoreWithTier (
                Key Uint64 NOT NULL, PRIMARY KEY (Key), TIER cold ()
            ) WITH (STORE = COLUMN);
        )sql"), "TIER");
        AssertSuccess(ExecuteScheme<UseQueryService>(queryClient, session, R"sql(
            CREATE TABLE ColumnTable (Key Uint64 NOT NULL, PRIMARY KEY (Key))
            WITH (STORE = COLUMN);
        )sql"));
        AssertFailure(ExecuteScheme<UseQueryService>(queryClient, session,
            "ALTER TABLE ColumnTable ADD TIER cold ();"), "TIER");
    }
}

} // namespace NKikimr::NKqp
