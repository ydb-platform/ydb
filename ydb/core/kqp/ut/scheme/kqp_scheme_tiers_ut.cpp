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
