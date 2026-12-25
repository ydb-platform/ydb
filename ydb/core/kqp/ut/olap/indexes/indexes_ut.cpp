
#include <ydb/core/base/counters.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/formats/arrow/serializer/native.h>
#include <ydb/core/kqp/ut/common/columnshard.h>
#include <ydb/core/kqp/ut/common/olap_indexes_enums.h>
#include <ydb/core/kqp/ut/olap/combinatory/variator.h>
#include <ydb/core/kqp/ut/olap/helpers/local.h>
#include <ydb/core/kqp/ut/olap/helpers/plan_step.h>
#include <ydb/core/kqp/ut/olap/helpers/writer.h>
#include <ydb/core/statistics/events.h>
#include <ydb/core/tx/columnshard/engines/changes/compaction.h>
#include <ydb/core/tx/columnshard/engines/changes/with_appended.h>
#include <ydb/core/local_indexes/bloom/const.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/test_helper/columnshard_ut_common.h>
#include <ydb/core/tx/columnshard/test_helper/controllers.h>
#include <ydb/core/tx/columnshard/test_helper/test_combinator.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status_codes.h>

#include <library/cpp/string_utils/base64/base64.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/datetime/base.h>
#include <util/generic/serialized_enum.h>

#include <format>

namespace NKikimr::NKqp {
static void ExecQuery(TKikimrRunner& kikimr, bool useQueryService, const TString& query) {
    if (useQueryService) {
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    } else {
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
    }
}

static void ExecQueryExpectErrorContains(TKikimrRunner& kikimr, bool useQueryService, const TString& query, TStringBuf needle) {
    if (useQueryService) {
        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_C(result.GetIssues().ToString().contains(needle),
            "Expected error containing '" << needle << "', got: " << result.GetIssues().ToString());
    } else {
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_C(result.GetIssues().ToString().contains(needle),
            "Expected error containing '" << needle << "', got: " << result.GetIssues().ToString());
    }
}

static TKikimrSettings MakeLocalIndexOnInsertTestSettings() {
    auto settings = TKikimrSettings().SetColumnShardAlterObjectEnabled(true);
    settings.AppConfig.MutableFeatureFlags()->SetEnableLocalMinMaxIndex(true);
    settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
    settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
    return settings;
}

static void AssertColumnAndIndexEntityIdsDisjoint(
    const NKikimrSchemeOp::TColumnTableSchema& schema, const TString& contextLabel)
{
    THashSet<ui32> columnIds;
    ui32 maxColumnId = 0;
    for (const auto& column : schema.GetColumns()) {
        UNIT_ASSERT_C(column.HasId(), contextLabel << ": column '" << column.GetName() << "' has no id");
        const ui32 columnId = column.GetId();
        UNIT_ASSERT_C(columnIds.emplace(columnId).second,
            contextLabel << ": duplicate column id " << columnId);
        maxColumnId = Max(maxColumnId, columnId);
    }

    THashSet<ui32> indexIds;
    for (const auto& index : schema.GetIndexes()) {
        UNIT_ASSERT_C(index.HasId(), contextLabel << ": index '" << index.GetName() << "' has no id");
        const ui32 indexId = index.GetId();
        UNIT_ASSERT_C(indexIds.emplace(indexId).second,
            contextLabel << ": duplicate index id " << indexId);
        UNIT_ASSERT_C(!columnIds.contains(indexId),
            contextLabel << ": index '" << index.GetName() << "' id " << indexId
                         << " overlaps with a column id (max column id is " << maxColumnId << ")");
    }
}

static void AssertTableEntityIdsDisjoint(TKikimrRunner& kikimr, const TString& tablePath, const TString& contextLabel)
{
    auto desc = kikimr.GetTestClient().Ls(tablePath);
    UNIT_ASSERT_C(desc->Record.GetPathDescription().HasColumnTableDescription(), contextLabel);
    AssertColumnAndIndexEntityIdsDisjoint(
        desc->Record.GetPathDescription().GetColumnTableDescription().GetSchema(), contextLabel);
}

static ui32 GetColumnIdByName(const NKikimrSchemeOp::TColumnTableSchema& schema, const TString& name)
{
    for (const auto& column : schema.GetColumns()) {
        if (column.GetName() == name) {
            UNIT_ASSERT(column.HasId());
            return column.GetId();
        }
    }
    ythrow yexception() << "column not found: " << name;
}

static void CreateMixedDateIndexTable(TKikimrRunner& kikimr) {
    ExecQuery(kikimr, true, R"(
        CREATE TABLE `/Root/mixedDateIndexes` (
            key Int32 NOT NULL,
            ts_mm Timestamp,
            dt_mm Datetime,
            ts64_mm Timestamp64,
            ts64_bloom Timestamp64,
            PRIMARY KEY (key),
            INDEX idx_ts_mm LOCAL USING min_max ON (ts_mm),
            INDEX idx_dt_mm LOCAL USING min_max ON (dt_mm),
            INDEX idx_ts64_mm LOCAL USING min_max ON (ts64_mm),
            INDEX idx_ts64_bloom LOCAL USING bloom_filter ON (ts64_bloom)
        ) PARTITION BY HASH (key) WITH (STORE = COLUMN, PARTITION_COUNT = 1);
    )");
    ExecQuery(kikimr, true, R"(
        ALTER OBJECT `/Root/mixedDateIndexes` (TYPE TABLE) SET (
            ACTION = UPSERT_OPTIONS,
            `INSERT_OPTIONS.BUILD_INDEXES_ENABLED` = `true`
        );
    )");
    ExecQuery(kikimr, true, R"(
        REPLACE INTO `/Root/mixedDateIndexes` (key, ts_mm, dt_mm, ts64_mm, ts64_bloom) VALUES
            (1, Timestamp("2024-06-01T00:00:00Z"), Datetime("2024-06-01T00:00:00Z"),
                Timestamp64("2024-06-01T00:00:00Z"), Timestamp64("2024-06-01T00:00:00Z"));
    )");
}

static void AssertMixedDateIndexKeepsMatchingRow(const TString& query, const NYdb::TParams& params) {
    auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
    settings.AppConfig.MutableFeatureFlags()->SetEnableLocalMinMaxIndex(true);
    settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
    settings.AppConfig.MutableColumnShardConfig()->SetReaderClassName("SIMPLE");
    TKikimrRunner kikimr(settings);
    auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
    CreateMixedDateIndexTable(kikimr);

    const intptr_t checksBefore = csController->GetIndexesApprovedOnSelect().Val() + csController->GetIndexesSkippingOnSelect().Val();
    auto result = kikimr.GetQueryClient().ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params).GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    UNIT_ASSERT_C(csController->GetIndexesApprovedOnSelect().Val() + csController->GetIndexesSkippingOnSelect().Val() > checksBefore,
        "date index was not checked");
    CompareYson("[[1u]]", FormatResultSetYson(result.GetResultSet(0)));
}

static void AssertDateMinMaxIndexSkipsPortion(const TString& query, const TString& message) {
    auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
    settings.AppConfig.MutableFeatureFlags()->SetEnableLocalMinMaxIndex(true);
    settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
    settings.AppConfig.MutableColumnShardConfig()->SetReaderClassName("SIMPLE");
    TKikimrRunner kikimr(settings);
    auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
    CreateMixedDateIndexTable(kikimr);

    const intptr_t skippedBefore = csController->GetIndexesSkippingOnSelect().Val();
    auto result = kikimr.GetQueryClient().ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    CompareYson("[[0u]]", FormatResultSetYson(result.GetResultSet(0)));
    UNIT_ASSERT_C(csController->GetIndexesSkippingOnSelect().Val() > skippedBefore, message);
}

Y_UNIT_TEST_SUITE(KqpOlapIndexes) {
    Y_UNIT_TEST(CreateMinMaxIndex, EUseQueryService, ELocalIndexAsSchemeObject) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        const bool LocalIndexAsSchemeObject = (Arg<1>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = TKikimrSettings()
            .SetColumnShardAlterObjectEnabled(true)
            .SetWithSampleTables(false);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(LocalIndexAsSchemeObject);
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapStandaloneTable();

        ExecQuery(kikimr, UseQueryService, R"(ALTER OBJECT `/Root/olapTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=index_minmax_level, TYPE=MIN_MAX,
            FEATURES=`{"column_name" : "level"}`);
        )");
    }

    Y_UNIT_TEST(MinMaxIndexAppliedToDataAfterCompaction, EUseQueryService, ELocalIndexAsSchemeObject) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        const bool LocalIndexAsSchemeObject = (Arg<1>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(LocalIndexAsSchemeObject);
        TKikimrRunner kikimr(settings);

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        csController->SetOverrideMemoryLimitForPortionReading(1e+10);
        csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());

        auto helper = TLocalHelper(kikimr);
        helper.CreateTestOlapTable();
        helper.SetForcedCompaction();
        auto tableClient = kikimr.GetTableClient();

        Tests::NCommon::TLoggerInit(kikimr)
            .SetComponents({ NKikimrServices::TX_COLUMNSHARD }, "CS")
            .SetPriority(NActors::NLog::PRI_DEBUG)
            .Initialize();

        {
            WriteTestData(kikimr, "/Root/olapStore/olapTable", 1000000, 300000000, 10000);
            WriteTestData(kikimr, "/Root/olapStore/olapTable", 1100000, 300100000, 10000);
            WriteTestData(kikimr, "/Root/olapStore/olapTable", 1200000, 300200000, 10000);
            WriteTestData(kikimr, "/Root/olapStore/olapTable", 1300000, 300300000, 10000);
            WriteTestData(kikimr, "/Root/olapStore/olapTable", 1400000, 300400000, 10000);
            WriteTestData(kikimr, "/Root/olapStore/olapTable", 2000000, 200000000, 70000);
            WriteTestData(kikimr, "/Root/olapStore/olapTable", 3000000, 100000000, 110000);
        }
        csController->WaitCompactions(TDuration::Seconds(5));

        ExecQuery(kikimr, UseQueryService,
            TStringBuilder() << R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_level, TYPE=MIN_MAX,
                    FEATURES=`{"column_name" : "level"}`);
                )");
        ExecQuery(kikimr, UseQueryService,
            TStringBuilder() << R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_resource_id, TYPE=MIN_MAX,
                    FEATURES=`{"column_name" : "resource_id"}`);
                )");
        ExecQuery(kikimr, UseQueryService,
            TStringBuilder() << "ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_OPTIONS, SCHEME_NEED_ACTUALIZATION=`true`);");
        csController->WaitActualization(TDuration::Seconds(30), /*waitWrites=*/true);
        // Make the just-actualized portions (with index data) visible to the following scan.
        AdvancePlanStep(kikimr);
        {
            auto it = tableClient
                          .StreamExecuteScanQuery(R"(
                --!syntax_v1

                SELECT
                    COUNT(*)
                FROM `/Root/olapStore/olapTable`
                WHERE level = -1
            )")
                          .GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            CompareYson(result, R"([[0u;]])");
            UNIT_ASSERT_VALUES_EQUAL(csController->GetIndexesSkippedNoData().Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(csController->GetIndexesApprovedOnSelect().Val(), 0);
            UNIT_ASSERT_C(
                csController->GetIndexesApprovedOnSelect().Val() < csController->GetIndexesSkippingOnSelect().Val(),
                TStringBuilder()
                    << "approved: "
                    << csController->GetIndexesApprovedOnSelect().Val()
                    << ", skipped: "
                    << csController->GetIndexesSkippingOnSelect().Val());
        }
    }
    TString scriptChunkDetailsMinMaxWithLocalDBStorage = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            pk Uint64 NOT NULL,
            field Utf8,
            PRIMARY KEY (pk)
        )
        PARTITION BY HASH(pk)
        WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (pk, field) VALUES (1u, 'x');
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=field_mm, TYPE=MIN_MAX, FEATURES=`{"column_name" : "field"}`);
        ------
        ONE_ACTUALIZATION
        ------
        READ: SELECT COALESCE(sum(CAST(ChunkDetails = "{\"min\":\"x\",\"max\":\"x\"}" as Uint32) ), 0) = count(ChunkDetails) FROM `/Root/ColumnTable/.sys/primary_index_stats` WHERE EntityName="field_mm";
        EXPECTED: [[%true]]
        ------
        WAIT_BACKGROUND_PROCESSES
    )";

    Y_UNIT_TEST(ChunkDetailsMinMaxWithLocalDBStorage, ELocalIndexAsSchemeObject) {
        const bool LocalIndexAsSchemeObject = (Arg<0>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = TKikimrSettings().SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(LocalIndexAsSchemeObject);
        Variator::ToExecutor(Variator::SingleScript(scriptChunkDetailsMinMaxWithLocalDBStorage)).Execute(settings);
    }

    TString scriptChunkDetailsMinMaxWithBSStorage = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            pk Uint64 NOT NULL,
            field Utf8,
            PRIMARY KEY (pk)
        )
        PARTITION BY HASH(pk)
        WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (pk, field) VALUES (1u, 'x');
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=field_mm, TYPE=MIN_MAX, FEATURES=`{"storage_id": "__DEFAULT", "column_name" : "field"}`);
        ------
        ONE_ACTUALIZATION
        ------
        READ: SELECT COALESCE(sum(CAST(ChunkDetails = "{\"min\":\"x\",\"max\":\"x\"}" as Uint32) ), 0) = count(ChunkDetails) FROM `/Root/ColumnTable/.sys/primary_index_stats` WHERE EntityName="field_mm";
        EXPECTED: [[%true]]
        ------
        WAIT_BACKGROUND_PROCESSES
    )";

    Y_UNIT_TEST(ChunkDetailsMinMaxWithBSStorage, ELocalIndexAsSchemeObject) {
        const bool LocalIndexAsSchemeObject = (Arg<0>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = TKikimrSettings().SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(LocalIndexAsSchemeObject);
        Variator::ToExecutor(Variator::SingleScript(scriptChunkDetailsMinMaxWithBSStorage)).Execute(settings);
    }


    Y_UNIT_TEST(CannotHaveTwoMinMaxAndBloomFilterIndexesOnOneColumn, EUseQueryService, ELocalIndexAsSchemeObject) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        const bool LocalIndexAsSchemeObject = (Arg<1>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = TKikimrSettings()
            .SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableLocalMinMaxIndex(true);
        settings.FeatureFlags.SetEnableLocalIndexAsSchemeObject(LocalIndexAsSchemeObject);
        settings.AppConfig.MutableColumnShardConfig()->SetAlterObjectEnabled(true);
        TKikimrRunner kikimr(settings);

        auto helper = TLocalHelper(kikimr);
        helper.CreateTestOlapStandaloneTable();
        helper.SetForcedCompaction();
        auto tableClient = kikimr.GetTableClient();
        auto queryServiceCLient = kikimr.GetQueryClient();
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        csController->SetOverrideMemoryLimitForPortionReading(1e+10);
        csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());

        auto runDDLQuery = [&](TString query) {
            if (UseQueryService) {
                auto result = queryServiceCLient.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
                return *static_cast<NYdb::TStatus*>(&result);
            } else {
                return tableClient.CreateSession().GetValueSync().GetSession().ExecuteSchemeQuery(query).GetValueSync();
            }
        };

        auto assertDDLQueryOk = [&](TString query) {
            auto result = runDDLQuery(query);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };

        auto assertDDLQueryNotOk = [&](TString query) {
            auto result = runDDLQuery(query);
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
        };


        assertDDLQueryOk(R"(
            CREATE TABLE `/Root/test_cannot_have_two_indexes_on_one_column` (
                `key` Int32 NOT NULL,
                `value` Utf8 NOT NULL,
                PRIMARY KEY (`key`)
            )
            PARTITION BY HASH (`key`)
            WITH (
                STORE = COLUMN
            );
            ALTER TABLE `/Root/test_cannot_have_two_indexes_on_one_column` ADD INDEX `value_mm` LOCAL USING min_max ON(`value`);
        )");
        assertDDLQueryNotOk(R"(
                ALTER TABLE `/Root/test_cannot_have_two_indexes_on_one_column` ADD INDEX `value_mm2` LOCAL USING min_max ON(`value`);
            )");

        assertDDLQueryOk(R"(
                ALTER TABLE `/Root/test_cannot_have_two_indexes_on_one_column` ADD INDEX `value_bloom` LOCAL USING bloom_filter ON(`value`);
            )");
        assertDDLQueryNotOk(R"(
                ALTER TABLE `/Root/test_cannot_have_two_indexes_on_one_column` ADD INDEX `value_bloom2` LOCAL USING bloom_filter ON(`value`);
            )");

        assertDDLQueryOk(R"(
                ALTER TABLE `/Root/test_cannot_have_two_indexes_on_one_column` ADD INDEX `value_bloom_ngram` LOCAL USING bloom_ngram_filter ON(`value`)
                            WITH (ngram_size = 3, false_positive_probability = 0.01, case_sensitive = true);

                )");
        assertDDLQueryOk(R"(
                ALTER TABLE `/Root/test_cannot_have_two_indexes_on_one_column` ADD INDEX `value_bloom_ngram2` LOCAL USING bloom_ngram_filter ON(`value`)
                                WITH (ngram_size = 3, false_positive_probability = 0.01, case_sensitive = true);
            )");

        assertDDLQueryNotOk(R"(
                CREATE TABLE `/Root/two_minmax_in_create` (
                    `key` Int32 NOT NULL,
                    `value` String NOT NULL,
                    INDEX `mm1` LOCAL USING min_max ON(`value`),
                    INDEX `mm2` LOCAL USING min_max ON(`value`),
                    PRIMARY KEY (`key`)
                )
                PARTITION BY HASH (`key`)
                WITH (
                    STORE = COLUMN
                );
            )");

        assertDDLQueryOk(R"(
            CREATE TABLE `/Root/two_minmax_via_alter_object` (
                `key` Int32 NOT NULL,
                `value` String NOT NULL,
                PRIMARY KEY (`key`)
            )
            PARTITION BY HASH (`key`)
            WITH (
                STORE = COLUMN
            );
        )");
        assertDDLQueryOk(R"(
            ALTER OBJECT `/Root/two_minmax_via_alter_object` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=mm_a, TYPE=MIN_MAX, FEATURES=`{"column_name": "value"}`);
        )");
        assertDDLQueryNotOk(R"(
            ALTER OBJECT `/Root/two_minmax_via_alter_object` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=mm_b, TYPE=MIN_MAX, FEATURES=`{"column_name": "value"}`);
        )");

    }


    TString scriptMinMaxIndexOnInsertEnabled = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            pk Uint64 NOT NULL,
            field Utf8,
            PRIMARY KEY (pk)
        )
        PARTITION BY HASH(pk)
        WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `INSERT_OPTIONS.BUILD_INDEXES_ENABLED`=`true`);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=field_mm, TYPE=MIN_MAX, FEATURES=`{"column_name" : "field"}`);
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (pk, field) VALUES (1u, 'x');
        ------
        READ: SELECT COALESCE(sum(CAST(ChunkDetails = "{\"min\":\"x\",\"max\":\"x\"}" as Uint32) ), 0) = count(ChunkDetails) FROM `/Root/ColumnTable/.sys/primary_index_stats` WHERE EntityName="field_mm";
        EXPECTED: [[%true]]
    )";
    Y_UNIT_TEST(MinMaxIndexOnInsertEnabled) {
        Variator::ToExecutor(Variator::SingleScript(scriptMinMaxIndexOnInsertEnabled))
            .Execute(TKikimrSettings().SetColumnShardAlterObjectEnabled(true));
    }

    TString scriptMinMaxIndexOnInsertDisabledByDefault = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            pk Uint64 NOT NULL,
            field Utf8,
            PRIMARY KEY (pk)
        )
        PARTITION BY HASH(pk)
        WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=field_mm, TYPE=MIN_MAX, FEATURES=`{"column_name" : "field"}`);
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (pk, field) VALUES (1u, 'x');
        ------
        READ: SELECT COUNT(*) FROM `/Root/ColumnTable/.sys/primary_index_stats` WHERE EntityName="field_mm";
        EXPECTED: [[0u;]]
    )";
    Y_UNIT_TEST(MinMaxIndexOnInsertDisabledByDefault) {
        Variator::ToExecutor(Variator::SingleScript(scriptMinMaxIndexOnInsertDisabledByDefault))
            .Execute(TKikimrSettings().SetColumnShardAlterObjectEnabled(true));
    }

    TString scriptMinMaxIndexOnInsertMinBlobBytes = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            pk Uint64 NOT NULL,
            field Utf8,
            PRIMARY KEY (pk)
        )
        PARTITION BY HASH(pk)
        WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `INSERT_OPTIONS.BUILD_INDEXES_ENABLED`=`true`, `INSERT_OPTIONS.BUILD_INDEXES_MIN_BLOB_BYTES`=`500`);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=field_mm, TYPE=MIN_MAX, FEATURES=`{"column_name" : "field"}`);
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (pk, field) VALUES (1u, 'small');
        ------
        READ: SELECT COUNT(*) FROM `/Root/ColumnTable/.sys/primary_index_stats` WHERE EntityName="field_mm";
        EXPECTED: [[0u;]]
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (pk, field) VALUES (2u, '__BIG_VALUE__');
        ------
        READ: SELECT COUNT(*) > 0u FROM `/Root/ColumnTable/.sys/primary_index_stats` WHERE EntityName="field_mm";
        EXPECTED: [[%true]]
    )";
    Y_UNIT_TEST(MinMaxIndexOnInsertMinBlobBytes) {
        TString bigValue;
        bigValue.reserve(10000);
        for (size_t i = 0; i < 10000; ++i) {
            bigValue.push_back(static_cast<char>('a' + ((i * 7 + 11) % 26)));
        }
        TString script = scriptMinMaxIndexOnInsertMinBlobBytes;
        size_t pos = 0;
        while ((pos = script.find("__BIG_VALUE__", pos)) != TString::npos) {
            script.replace(pos, 13, bigValue);
            pos += bigValue.size();
        }
        Variator::ToExecutor(Variator::SingleScript(script)).Execute(TKikimrSettings().SetColumnShardAlterObjectEnabled(true));
    }

    TString scriptMinMaxIndexOnInsertDeleteSkipped = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTable` (
            pk Uint64 NOT NULL,
            field Utf8,
            PRIMARY KEY (pk)
        )
        PARTITION BY HASH(pk)
        WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `INSERT_OPTIONS.BUILD_INDEXES_ENABLED`=`true`);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=field_mm, TYPE=MIN_MAX, FEATURES=`{"column_name" : "field"}`);
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTable` (pk, field) VALUES (1u, 'x');
        DELETE FROM `/Root/ColumnTable` WHERE pk = 1u;
        ------
        READ: SELECT COUNT(*) FROM `/Root/ColumnTable/.sys/primary_index_stats` WHERE EntityName="field_mm";
        EXPECTED: [[1u;]]
    )";
    Y_UNIT_TEST(MinMaxIndexOnInsertDeleteSkipped) {
        Variator::ToExecutor(Variator::SingleScript(scriptMinMaxIndexOnInsertDeleteSkipped))
            .Execute(TKikimrSettings().SetColumnShardAlterObjectEnabled(true));
    }

    TString scriptAllScalarIndexesOnInsert = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTableAllIdx` (
            pk Uint64 NOT NULL,
            field Utf8,
            val Uint64,
            PRIMARY KEY (pk)
        )
        PARTITION BY HASH(pk)
        WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTableAllIdx` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `INSERT_OPTIONS.BUILD_INDEXES_ENABLED`=`true`);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTableAllIdx` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_minmax, TYPE=MIN_MAX, FEATURES=`{"column_name" : "field"}`);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTableAllIdx` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_bloom, TYPE=BLOOM_FILTER,
            FEATURES=`{"column_name" : "field", "false_positive_probability" : 0.01}`);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTableAllIdx` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_ngram, TYPE=BLOOM_NGRAMM_FILTER,
            FEATURES=`{"column_name" : "field", "ngramm_size" : 3, "false_positive_probability" : 0.01, "case_sensitive" : false}`);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTableAllIdx` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_cms, TYPE=COUNT_MIN_SKETCH,
            FEATURES=`{"column_names" : ["field"]}`);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTableAllIdx` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_minmax_val, TYPE=MIN_MAX, FEATURES=`{"column_name" : "val"}`);
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTableAllIdx` (pk, field, val) VALUES (1u, 'alpha_beta_gamma', 42u);
        ------
        READ: SELECT COALESCE(sum(CAST(ChunkDetails = "{\"min\":\"alpha_beta_gamma\",\"max\":\"alpha_beta_gamma\"}" as Uint32) ), 0) = count(ChunkDetails) FROM `/Root/ColumnTableAllIdx/.sys/primary_index_stats` WHERE EntityName="idx_minmax";
        EXPECTED: [[%true]]
        ------
        READ: SELECT COUNT(*) FROM (SELECT EntityName FROM `/Root/ColumnTableAllIdx/.sys/primary_index_stats` WHERE EntityName IN ("idx_bloom", "idx_ngram", "idx_cms", "idx_minmax_val") GROUP BY EntityName);
        EXPECTED: [[4u;]]
    )";
    Y_UNIT_TEST(AllScalarColumnShardIndexesOnInsert) {
        auto settings = TKikimrSettings().SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(false);
        Variator::ToExecutor(Variator::SingleScript(scriptAllScalarIndexesOnInsert))
            .Execute(settings);
    }

    TString scriptCategoryBloomIndexOnInsert = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTableCatBloom` (
            pk Uint64 NOT NULL,
            payload JsonDocument,
            PRIMARY KEY (pk)
        )
        PARTITION BY HASH(pk)
        WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTableCatBloom` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `INSERT_OPTIONS.BUILD_INDEXES_ENABLED`=`true`, `SCAN_READER_POLICY_NAME`=`SIMPLE`);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTableCatBloom` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=payload, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
            `DATA_EXTRACTOR_CLASS_NAME`=`JSON_SCANNER`, `FORCE_SIMD_PARSING`=`true`, `SCAN_FIRST_LEVEL_ONLY`=`false`,
            `COLUMNS_LIMIT`=`1024`, `SPARSED_DETECTOR_KFF`=`10`, `MEM_LIMIT_CHUNK`=`1000`, `OTHERS_ALLOWED_FRACTION`=`0.5`);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTableCatBloom` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_cat_bloom, TYPE=CATEGORY_BLOOM_FILTER,
            FEATURES=`{"column_name" : "payload", "false_positive_probability" : 0.01}`);
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTableCatBloom` (pk, payload) VALUES (1u, JsonDocument('{"a.b.c" : "val1"}'));
        ------
        READ: SELECT COUNT(*) > 0u FROM `/Root/ColumnTableCatBloom/.sys/primary_index_stats` WHERE EntityName="idx_cat_bloom";
        EXPECTED: [[%true]]
    )";
    Y_UNIT_TEST(CategoryBloomIndexOnInsert) {
        Variator::ToExecutor(Variator::SingleScript(scriptCategoryBloomIndexOnInsert))
            .Execute(TKikimrSettings().SetColumnShardAlterObjectEnabled(true));
    }

    TString scriptLocalIndexesOnInsertInCreateTable = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTableLocalIdx` (
            pk Uint64 NOT NULL,
            field Utf8,
            PRIMARY KEY (pk),
            INDEX idx_minmax LOCAL USING min_max ON (field),
            INDEX idx_bloom LOCAL USING bloom_filter ON (field) WITH (false_positive_probability = 0.01),
            INDEX idx_ngram LOCAL USING bloom_ngram_filter ON (field)
                WITH (ngram_size = 3, false_positive_probability = 0.01, case_sensitive = false)
        )
        PARTITION BY HASH(pk)
        WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTableLocalIdx` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `INSERT_OPTIONS.BUILD_INDEXES_ENABLED`=`true`, `SCHEME_NEED_ACTUALIZATION`=`true`);
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTableLocalIdx` (pk, field) VALUES (1u, 'alpha_beta_gamma');
        ------
        READ: SELECT COUNT(*) > 0u FROM `/Root/ColumnTableLocalIdx/.sys/primary_index_stats` WHERE EntityName="idx_minmax";
        EXPECTED: [[%true]]
        ------
        READ: SELECT COUNT(*) FROM (SELECT EntityName FROM `/Root/ColumnTableLocalIdx/.sys/primary_index_stats` WHERE EntityName IN ("idx_bloom", "idx_ngram") GROUP BY EntityName);
        EXPECTED: [[2u;]]
    )";
    Y_UNIT_TEST(LocalIndexesOnInsertInCreateTable) {
        Variator::ToExecutor(Variator::SingleScript(scriptLocalIndexesOnInsertInCreateTable)).Execute(MakeLocalIndexOnInsertTestSettings());
    }

    TString scriptLocalIndexesOnInsertViaAddIndex = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/ColumnTableLocalAdd` (
            pk Uint64 NOT NULL,
            field Utf8,
            PRIMARY KEY (pk)
        )
        PARTITION BY HASH(pk)
        WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/ColumnTableLocalAdd` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `INSERT_OPTIONS.BUILD_INDEXES_ENABLED`=`true`);
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTableLocalAdd` ADD INDEX idx_minmax LOCAL USING min_max ON (field);
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTableLocalAdd` ADD INDEX idx_bloom LOCAL USING bloom_filter ON (field) WITH (false_positive_probability = 0.01);
        ------
        SCHEMA:
        ALTER TABLE `/Root/ColumnTableLocalAdd` ADD INDEX idx_ngram LOCAL USING bloom_ngram_filter ON (field)
            WITH (ngram_size = 3, false_positive_probability = 0.01, case_sensitive = false);
        ------
        DATA:
        REPLACE INTO `/Root/ColumnTableLocalAdd` (pk, field) VALUES (1u, 'alpha_beta_gamma');
        ------
        READ: SELECT COALESCE(sum(CAST(ChunkDetails = "{\"min\":\"alpha_beta_gamma\",\"max\":\"alpha_beta_gamma\"}" as Uint32) ), 0) = count(ChunkDetails) FROM `/Root/ColumnTableLocalAdd/.sys/primary_index_stats` WHERE EntityName="idx_minmax";
        EXPECTED: [[%true]]
        ------
        READ: SELECT COUNT(*) FROM (SELECT EntityName FROM `/Root/ColumnTableLocalAdd/.sys/primary_index_stats` WHERE EntityName IN ("idx_bloom", "idx_ngram") GROUP BY EntityName);
        EXPECTED: [[2u;]]
    )";
    Y_UNIT_TEST(LocalIndexesOnInsertViaAddIndex) {
        Variator::ToExecutor(Variator::SingleScript(scriptLocalIndexesOnInsertViaAddIndex)).Execute(MakeLocalIndexOnInsertTestSettings());
    }

    Y_UNIT_TEST(AlterIndexOnNotExistingTableResultsInError, EUseQueryService, ELocalIndexAsSchemeObject) {
        const bool useQueryService = (Arg<0>() == EUseQueryService::QueryService);
        const bool localIndexAsSchemeObject = (Arg<1>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = TKikimrSettings()
            .SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableLocalMinMaxIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(localIndexAsSchemeObject);
        TKikimrRunner kikimr(settings);

        auto helper = TLocalHelper(kikimr);
        helper.CreateTestOlapStandaloneTable();
        helper.SetForcedCompaction();
        auto tableClient = kikimr.GetTableClient();
        auto queryServiceCLient = kikimr.GetQueryClient();
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        csController->SetOverrideMemoryLimitForPortionReading(1e+10);
        csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());

        auto runDDLQuery = [&](TString query) {
            if (useQueryService) {
                auto result = queryServiceCLient.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
                return *static_cast<NYdb::TStatus*>(&result);
            } else {
                return tableClient.CreateSession().GetValueSync().GetSession().ExecuteSchemeQuery(query).GetValueSync();
            }
        };

        auto assertDDLQueryOk = [&](TString query) {
            auto result = runDDLQuery(query);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };


        assertDDLQueryOk(R"(
            CREATE TABLE `/Root/minmax_test_applied_applied` (
                `key` Int32 NOT NULL,
                `value` String NOT NULL,
                PRIMARY KEY (`key`)
            )
            PARTITION BY HASH (`key`)
            WITH (
                STORE = COLUMN
            );
        )");

        NYdb::TStatus status = runDDLQuery(R"(
            ALTER TABLE `/Root/minmax_test_table_doesnt_exist` ADD INDEX `value_mm` LOCAL USING min_max ON(`value`);
        )");

        UNIT_ASSERT_C(!status.IsSuccess(), status.GetIssues().ToString());
    }

    Y_UNIT_TEST(LocalIndexesUsedInQueries, EUseQueryService, ELocalIndexAsSchemeObject) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        const bool LocalIndexAsSchemeObject = (Arg<1>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = TKikimrSettings()
            .SetColumnShardAlterObjectEnabled(true)
            .SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableLocalMinMaxIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(LocalIndexAsSchemeObject);
        TKikimrRunner kikimr(settings);

        auto helper = TLocalHelper(kikimr);
        helper.CreateTestOlapStandaloneTable();
        helper.SetForcedCompaction();
        auto tableClient = kikimr.GetTableClient();
        auto queryServiceCLient = kikimr.GetQueryClient();
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        csController->SetOverrideMemoryLimitForPortionReading(1e+10);
        csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());


        auto assertDDLQueryOk = [&](TString query) {
            if (UseQueryService) {
                auto result = queryServiceCLient.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            } else {
                auto session = tableClient.CreateSession().GetValueSync().GetSession();
                auto res = session.ExecuteSchemeQuery(query).GetValueSync();
                UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
            }
        };


        auto runDMLQuery = [&] (TString query) -> TString {
            auto result = queryServiceCLient.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            if (result.GetResultSets().empty()) {
                return "[]";
            }
            return FormatResultSetYson(result.GetResultSet(0));
        };

        assertDDLQueryOk(R"(
            CREATE TABLE `/Root/olap_indexes_applied_test` (
                `key` Int32 NOT NULL,
                `value` String NOT NULL,
                `value_bloom` String NOT NULL,
                PRIMARY KEY (`key`)
            )
            PARTITION BY HASH (`key`)
            WITH (
                STORE = COLUMN
            );
            ALTER TABLE `/Root/olap_indexes_applied_test`
            ADD INDEX idx_ngram LOCAL USING bloom_ngram_filter
                ON (`value_bloom`)
                ;

            ALTER TABLE `/Root/olap_indexes_applied_test` ADD INDEX `value_mm` LOCAL USING min_max ON(`value`);
        )");

        runDMLQuery(R"(
            $data1 = ListMap(ListFromRange(1, 1500001), ($x) -> { RETURN AsStruct($x AS item); });
            UPSERT INTO `/Root/olap_indexes_applied_test` (`key`, `value`, `value_bloom`) SELECT 
            CAST(item AS Int32) AS `key`,
            "Value_" || CAST(item AS String) AS `value`,
            "Value_" || CAST(item AS String) AS `value_bloom`,
            FROM AS_TABLE($data1);
        )");

        runDMLQuery(R"(
            $data2 = ListMap(ListFromRange(1, 1500001), ($x) -> { RETURN AsStruct($x AS item); });
            UPSERT INTO `/Root/olap_indexes_applied_test` (`key`, `value`, `value_bloom`) SELECT
            CAST(item AS Int32) AS `key`,
            "Value_" || CAST(item+1 AS String) AS `value`,
            "Value_" || CAST(item+1 AS String) AS `value_bloom`,
            FROM AS_TABLE($data2);
        )");

        CompactColumnTable(kikimr, "/Root/olap_indexes_applied_test");

        struct TQueryResult {
            ui64 CountResult;
            bool LocalIndexUsed;
        };

        auto runQuery = [&](TString text) -> TQueryResult {
            ui64 skippedAndApprovedBeforeQuery = csController->GetIndexesSkippingOnSelect().Val() + csController->GetIndexesApprovedOnSelect().Val();
            auto ysonArrayWithOneInteger = runDMLQuery(text);
            ui64 skippedAndApprovedAfterQuery = csController->GetIndexesSkippingOnSelect().Val() + csController->GetIndexesApprovedOnSelect().Val();

            return TQueryResult {
                .CountResult = NYT::NodeFromYsonString(ysonArrayWithOneInteger).AsList()[0].AsList()[0].AsUint64(),
                .LocalIndexUsed = skippedAndApprovedBeforeQuery < skippedAndApprovedAfterQuery
            };
        };

        TQueryResult resLess = runQuery(R"(
            SELECT COUNT(*) FROM `/Root/olap_indexes_applied_test` WHERE `value` < "Value_500000";
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(resLess.CountResult, 944450, "incorrect result for query with '<' filter over min_max-indexed column");
        UNIT_ASSERT_C(resLess.LocalIndexUsed, "query with '<' filter over min_max-indexed column doesn't use min_max index");

        TQueryResult resGreater = runQuery(R"(
            SELECT COUNT(*) FROM `/Root/olap_indexes_applied_test` WHERE `value` > "Value_500000";
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(resGreater.CountResult, 555549, "incorrect result for query with '>' filter over min_max-indexed column");
        UNIT_ASSERT_C(resGreater.LocalIndexUsed, "query with '>' filter over min_max-indexed column doesn't use min_max index");

        TQueryResult resLessOrEqual = runQuery(R"(
            SELECT COUNT(*) FROM `/Root/olap_indexes_applied_test` WHERE `value` <= "Value_500000";
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(resLessOrEqual.CountResult, 944451, "incorrect result for query with '<=' filter over min_max-indexed column");
        UNIT_ASSERT_C(resLessOrEqual.LocalIndexUsed, "query with '<=' filter over min_max-indexed column doesn't use min_max index");

        TQueryResult resGreaterOrEqual = runQuery(R"(
            SELECT COUNT(*) FROM `/Root/olap_indexes_applied_test` WHERE `value` >= "Value_500000";
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(resGreaterOrEqual.CountResult, 555550, "incorrect result for query with '>=' filter over min_max-indexed column");
        UNIT_ASSERT_C(resGreaterOrEqual.LocalIndexUsed, "query with '>=' filter over min_max-indexed column doesn't use min_max index");

        TQueryResult resBetween = runQuery(R"(
            SELECT COUNT(*) FROM `/Root/olap_indexes_applied_test` WHERE `value` BETWEEN "Value_500000" AND "Value_500001";
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(resBetween.CountResult, 2, "incorrect result for query with 'BETWEEN' filter over min_max-indexed column");
        UNIT_ASSERT_C(resBetween.LocalIndexUsed, "query with 'BETWEEN' filter over min_max-indexed column doesn't use min_max index");

        TQueryResult resAnd = runQuery(R"(
            SELECT COUNT(*) FROM `/Root/olap_indexes_applied_test` WHERE `value` >= "Value_500000" AND `value` <= "Value_500001";
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(resAnd.CountResult, 2, "incorrect result for query with '`col` >= ... AND `col` <= ...' filter over min_max-indexed column");
        UNIT_ASSERT_C(resAnd.LocalIndexUsed, "query with '`col` >= ... AND `col` <= ...' filter over min_max-indexed column doesn't use min_max index");

        TQueryResult resOr = runQuery(R"(
            SELECT COUNT(*) FROM `/Root/olap_indexes_applied_test` WHERE `value` >= "Value_500000" OR `value` <= "Value_500001";
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(resOr.CountResult, 1500000, "incorrect result for query with '`col` >= ... OR `col` <= ...' filter over min_max-indexed column");
        UNIT_ASSERT_C(resOr.LocalIndexUsed, "query with '`col` >= ... OR `col` <= ...' filter over min_max-indexed column doesn't use min_max index");

        TQueryResult resNeq = runQuery(R"(
            SELECT COUNT(*) FROM `/Root/olap_indexes_applied_test` WHERE `value` != "Value_500000";
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(resNeq.CountResult, 1499999, "incorrect result for query with '!=' filter over min_max-indexed column");
        UNIT_ASSERT_C(!resNeq.LocalIndexUsed, "query with '!=' filter over min_max-indexed column use min_max index, but it shouldn't");

        TQueryResult resIsNotNull = runQuery(R"(
            SELECT COUNT(*) FROM `/Root/olap_indexes_applied_test` WHERE `value` IS NOT NULL;
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(resIsNotNull.CountResult, 1500000, "incorrect result for query with 'IS NOT NULL' filter over min_max-indexed column");
        UNIT_ASSERT_C(!resIsNotNull.LocalIndexUsed, "query with 'IS NOT NULL' filter over min_max-indexed column use min_max index, but it shouldn't(will use in future, see https://github.com/ydb-platform/ydb/issues/38574)");

        TQueryResult resDistinctFromNull = runQuery(R"(
            SELECT COUNT(*) FROM `/Root/olap_indexes_applied_test` WHERE `value` IS DISTINCT FROM NULL;
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(resDistinctFromNull.CountResult, 1500000, "incorrect result for query with 'IS DISCTINCT FROM NULL' filter over min_max-indexed column");
        UNIT_ASSERT_C(!resDistinctFromNull.LocalIndexUsed, "query with 'IS DISCTINCT FROM NULL' filter over min_max-indexed column use min_max index, but it shouldn't(will use in future, see https://github.com/ydb-platform/ydb/issues/38574)");
        
        TQueryResult resBloom = runQuery(R"(
            SELECT COUNT(*) FROM `/Root/olap_indexes_applied_test` WHERE `value_bloom` LIKE '%alue?_50000%' ESCAPE '?';
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(resBloom.CountResult, 11, "incorrect result for query with 'LIKE' filter over bloom_ngram_filter-indexed column");
        UNIT_ASSERT_C(resBloom.LocalIndexUsed, "query with 'LIKE' filter over bloom_ngram_filter-indexed column doesn't use bloom_ngram_filter index)");
    }

    Y_UNIT_TEST(MinMaxIndexStoredInBSForStringsAndInLocalDBOtherwise, EUseQueryService, ELocalIndexAsSchemeObject) {
        const bool useQueryService = (Arg<0>() == EUseQueryService::QueryService);
        const bool localIndexAsSchemeObject = (Arg<1>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = TKikimrSettings()
            .SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableLocalMinMaxIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(localIndexAsSchemeObject);
        TKikimrRunner kikimr(settings);

        auto helper = TLocalHelper(kikimr);
        helper.CreateTestOlapStandaloneTable();
        helper.SetForcedCompaction();
        auto tableClient = kikimr.GetTableClient();
        auto queryServiceClient = kikimr.GetQueryClient();
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        csController->SetOverrideMemoryLimitForPortionReading(1e+10);
        csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());


        auto assertDDLQueryOk = [&](TString query) {
            if (useQueryService) {
                auto result = queryServiceClient.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            } else {
                auto session = tableClient.CreateSession().GetValueSync().GetSession();
                auto res = session.ExecuteSchemeQuery(query).GetValueSync();
                UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
            }
        };


        auto runDMLQuery = [&] (TString query) -> THashMap<TString, TVector<NYdb::TValue>> {
            auto result = queryServiceClient.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            THashMap<TString, TVector<NYdb::TValue>> columns;
            for(auto& rs: result.GetResultSets()) {
                NYdb::TResultSetParser rsParser(rs);
                while (rsParser.TryNextRow()) {
                    // THashMap<TString, NYdb::TValue> row;
                    for (size_t ci = 0; ci < rs.ColumnsCount(); ++ci) {
                        columns[rs.GetColumnsMeta()[ci].Name].emplace_back(rsParser.GetValue(ci));
                    }
                }
            }
            return columns;
        };

        assertDDLQueryOk(R"(
            CREATE TABLE `/Root/minmax_test_appropriate_storage_location` (
                `key` Int32 NOT NULL,
                `value_str` String NOT NULL,
                `value_utf` Utf8 NOT NULL,
                `value_int` Int32 NOT NULL,
                `value_ts` Timestamp NOT NULL,
                INDEX `value_str_mm` LOCAL USING min_max ON(`value_str`),
                INDEX `value_utf_mm` LOCAL USING min_max ON(`value_utf`),
                INDEX `value_int_mm` LOCAL USING min_max ON(`value_int`),
                INDEX `value_ts_mm` LOCAL USING min_max ON(`value_ts`),
                PRIMARY KEY (`key`)
            )
            PARTITION BY HASH (`key`)
            WITH (
                STORE = COLUMN
            );
        )");

        runDMLQuery(R"(
            $data1 = ListMap(ListFromRange(1, 1500001), ($x) -> { RETURN AsStruct($x AS item); });
            UPSERT INTO `/Root/minmax_test_appropriate_storage_location` (`key`, `value_str`, `value_utf`, `value_int`, `value_ts`) SELECT
            CAST(item AS Int32) AS `key`,
            "Value_" || CAST(item+1 AS String) AS `value_str`,
            CAST(item+1 AS Utf8) AS `value_utf`,
            CAST(item+1 AS Int32) as `value_int`,
            Unwrap(DateTime::FromSeconds(CAST(item+1 AS Uint32))) as `value_ts`
            FROM AS_TABLE($data1);
        )");

        runDMLQuery(R"(
            $data1 = ListMap(ListFromRange(1, 1500001), ($x) -> { RETURN AsStruct($x AS item); });
            UPSERT INTO `/Root/minmax_test_appropriate_storage_location` (`key`, `value_str`, `value_utf`, `value_int`, `value_ts`) SELECT
            CAST(item AS Int32) AS `key`,
            "Value_" || CAST(item AS String) AS `value_str`,
            CAST(item AS Utf8) AS `value_utf`,
            CAST(item AS Int32) as `value_int`,
            Unwrap(DateTime::FromSeconds(CAST(item AS Uint32))) as `value_ts`
            FROM AS_TABLE($data1);
        )");
        CompactColumnTable(kikimr, "/Root/minmax_test_appropriate_storage_location");


        using TQueryResult = TVector<TString>;

        auto runDMLQueryTyped = [&](TString text) -> TQueryResult {
            auto columns = runDMLQuery(text);
            TQueryResult res;
            for (const auto& row: columns["TierName"]) {
                UNIT_ASSERT(row.GetProto().has_text_value());
                res.push_back(row.GetProto().text_value());
            }
            return res;
        };

        {
            TQueryResult tierNamesStr = runDMLQueryTyped(R"(
                SELECT TierName FROM `/Root/minmax_test_appropriate_storage_location/.sys/primary_index_stats` WHERE EntityName == "value_str_mm";
            )");
            UNIT_ASSERT_VALUES_UNEQUAL_C(tierNamesStr.size(), 0, "portions are not min_max indexed with String column type");
            for (const auto& tierName: tierNamesStr) {
                UNIT_ASSERT_VALUES_EQUAL_C(tierName, "__DEFAULT", "min_max index must store its data is BS when building over String column");
            }
        }
        {
            TQueryResult tierNamesUtf8 = runDMLQueryTyped(R"(
                SELECT TierName FROM `/Root/minmax_test_appropriate_storage_location/.sys/primary_index_stats` WHERE EntityName == "value_utf_mm";
            )");
            UNIT_ASSERT_VALUES_UNEQUAL_C(tierNamesUtf8.size(), 0, "portions are not min_max indexed with Utf8 column type");
            for (const auto& tierName: tierNamesUtf8) {
                UNIT_ASSERT_VALUES_EQUAL_C(tierName, "__DEFAULT", "min_max index must store its data is BS when building over Utf8 column");
            }

        }
        {
            TQueryResult tierNamesInt = runDMLQueryTyped(R"(
                SELECT TierName FROM `/Root/minmax_test_appropriate_storage_location/.sys/primary_index_stats` WHERE EntityName == "value_int_mm";
            )");
            UNIT_ASSERT_VALUES_UNEQUAL_C(tierNamesInt.size(), 0, "portions are not min_max indexed with Int32 column type");
            for(auto& tierName: tierNamesInt) {
                UNIT_ASSERT_VALUES_EQUAL_C(tierName, "__LOCAL_METADATA", "min_max index must store its data is local database when building over Int32 column");
            }
        }
        {
            TQueryResult tierNamesTs = runDMLQueryTyped(R"(
                SELECT TierName FROM `/Root/minmax_test_appropriate_storage_location/.sys/primary_index_stats` WHERE EntityName == "value_ts_mm";
            )");
            UNIT_ASSERT_VALUES_UNEQUAL_C(tierNamesTs.size(), 0, "portions are not min_max indexed with Timestamp column type");
            for (const auto& tierName: tierNamesTs) {
                UNIT_ASSERT_VALUES_EQUAL_C(tierName, "__LOCAL_METADATA", "min_max index must store its data is local database when building over Timestamp column");
            }

        }
    }

    Y_UNIT_TEST(MinMaxNulls, EUseQueryService, ELocalIndexAsSchemeObject) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        const bool LocalIndexAsSchemeObject = (Arg<1>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = TKikimrSettings()
            .SetColumnShardAlterObjectEnabled(true)
            .SetWithSampleTables(false);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(LocalIndexAsSchemeObject);
        TKikimrRunner kikimr(settings);

        auto helper = TLocalHelper(kikimr);
        helper.CreateTestOlapStandaloneTable();
        helper.SetForcedCompaction();
        auto tableClient = kikimr.GetTableClient();
        auto queryServiceCLient = kikimr.GetQueryClient();
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        csController->SetOverrideMemoryLimitForPortionReading(1e+10);
        csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());


        auto assertDDLQueryOk = [&](TString query) {
            if (UseQueryService) {
                auto result = queryServiceCLient.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            } else {
                auto session = tableClient.CreateSession().GetValueSync().GetSession();
                auto res = session.ExecuteSchemeQuery(query).GetValueSync();
                UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
            }
        };


        auto runDMLQuery = [&] (TString query) -> TString {
            auto result = queryServiceCLient.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            if (result.GetResultSets().empty()) {
                return "[]";
            }
            return FormatResultSetYson(result.GetResultSet(0));
        };

        assertDDLQueryOk(R"(
            CREATE TABLE `/Root/minmax_nulls` (
                `key` Int32 NOT NULL,
                `null_value` String NULL,
                PRIMARY KEY (`key`)
            )
            PARTITION BY HASH (`key`)
            WITH (
                STORE = COLUMN
            );
        )");

        assertDDLQueryOk(R"(
            ALTER OBJECT `/Root/minmax_nulls` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=null_value_mm, TYPE=MIN_MAX, FEATURES=`{"column_name" : "null_value"}`);
        )");

        runDMLQuery(R"(
            $data1 = ListMap(ListFromRange(1, 1500001), ($x) -> { RETURN AsStruct($x AS item); });
            UPSERT INTO `/Root/minmax_nulls` (`key`, `null_value`)
            SELECT CAST(item AS Int32) AS `key`, CAST(Null AS String?) AS `null_value` FROM AS_TABLE($data1);
        )");

        runDMLQuery(R"(
            $data2 = ListMap(ListFromRange(1, 1500001), ($x) -> { RETURN AsStruct($x AS item); });
            UPSERT INTO `/Root/minmax_nulls` (`key`, `null_value`)
            SELECT CAST(item AS Int32) AS `key`, CAST(Null AS String?) AS `null_value` FROM AS_TABLE($data2);
        )");
        CompactColumnTable(kikimr, "/Root/minmax_nulls");

        auto init_approved = csController->GetIndexesApprovedOnSelect().Val();

        CompareYson(runDMLQuery(R"(
            SELECT COUNT(*) FROM `/Root/minmax_nulls` WHERE `null_value` < "Value_500000";
        )"), "[[0u]]");

        UNIT_ASSERT_VALUES_EQUAL(csController->GetIndexesApprovedOnSelect().Val(), init_approved);

        CompareYson(runDMLQuery(R"(
            SELECT COUNT(*) FROM `/Root/minmax_nulls` WHERE `null_value` > "Value_500000";
        )"), "[[0u]]");

        UNIT_ASSERT_VALUES_EQUAL(csController->GetIndexesApprovedOnSelect().Val(), init_approved);

    }

    Y_UNIT_TEST(CreateTableThenAddAndDropLocalBloomIndexesWithSqlSyntax, EUseQueryService, ELocalIndexAsSchemeObject) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        const bool LocalIndexAsSchemeObject = (Arg<1>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(LocalIndexAsSchemeObject);
        TKikimrRunner kikimr(settings);

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableWithLocalIndexes`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapTableWithLocalIndexes`
            ADD INDEX idx_bloom LOCAL USING bloom_filter
                ON (resource_id)
                WITH (false_positive_probability = 0.01);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapTableWithLocalIndexes`
            ADD INDEX idx_ngram LOCAL USING bloom_ngram_filter
                ON (resource_id)
                WITH (ngram_size = 3, false_positive_probability = 0.01, case_sensitive = true);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapTableWithLocalIndexes` DROP INDEX idx_bloom;
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapTableWithLocalIndexes` DROP INDEX idx_ngram;
        )");
    }

    Y_UNIT_TEST(AddAndDropLocalBloomIndexesWithSqlSyntax, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapStandaloneTable();

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapTable`
            ADD INDEX idx_bloom LOCAL USING bloom_filter
                ON (uid)
                WITH (false_positive_probability = 0.01);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapTable`
            ADD INDEX idx_ngram LOCAL USING bloom_ngram_filter
                ON (resource_id)
                WITH (ngram_size = 3, false_positive_probability = 0.01, case_sensitive = true);
        )");

        ExecQuery(kikimr, UseQueryService, "ALTER TABLE `/Root/olapTable` DROP INDEX idx_bloom;");
        ExecQuery(kikimr, UseQueryService, "ALTER TABLE `/Root/olapTable` DROP INDEX idx_ngram;");
    }

    // Reproduction of https://github.com/ydb-platform/ydb/issues/45739:
    // adding a bloom ngram index without a WITH clause must fall back to defaults
    // instead of failing with an internal error.
    Y_UNIT_TEST(AddLocalBloomNgramIndexWithoutWithClause, EUseQueryService, ELocalIndexAsSchemeObject) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        const bool LocalIndexAsSchemeObject = (Arg<1>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        TKikimrSettings settings{};
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(LocalIndexAsSchemeObject);
        TKikimrRunner kikimr(settings);

        ExecQuery(kikimr, UseQueryService, R"(
            CREATE TABLE `/Root/olapBloomWithoutWithClause` (
                `key` Int32 NOT NULL,
                `value1` String NOT NULL,
                `value2` String NOT NULL,
                INDEX idx_ngram1 LOCAL USING bloom_ngram_filter ON (`value1`),
                PRIMARY KEY (`key`)
            )
            PARTITION BY HASH (`key`)
            WITH (STORE = COLUMN);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapBloomWithoutWithClause`
            ADD INDEX idx_ngram2 LOCAL USING bloom_ngram_filter
                ON (`value2`);
        )");
    }

    // Reproduction of https://github.com/ydb-platform/ydb/issues/45738:
    // a bloom ngram index must be allowed on a String column (documented as supported),
    // not rejected as an inappropriate column type.
    Y_UNIT_TEST(AddLocalBloomNgramIndexOnStringColumn, EUseQueryService, ELocalIndexAsSchemeObject) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        const bool LocalIndexAsSchemeObject = (Arg<1>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = MakeLocalIndexOnInsertTestSettings();
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(LocalIndexAsSchemeObject);
        settings.AppConfig.MutableColumnShardConfig()->SetReaderClassName("SIMPLE");
        TKikimrRunner kikimr(settings);

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        csController->SetOverrideMemoryLimitForPortionReading(1e+10);
        csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());

        ExecQuery(kikimr, UseQueryService, R"(
            CREATE TABLE `/Root/olapStringNgram` (
                `key` Int32 NOT NULL,
                `value` String NOT NULL,
                PRIMARY KEY (`key`)
            )
            PARTITION BY HASH (`key`)
            WITH (STORE = COLUMN);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER TABLE `/Root/olapStringNgram`
            ADD INDEX idx_ngram LOCAL USING bloom_ngram_filter
                ON (`value`)
                WITH (ngram_size = 3, false_positive_probability = 0.01, case_sensitive = true);
        )");

        // Data (insert) goes through the query client; index probing uses scan queries, which push
        // the LIKE filter down to the shard where the ngram index checker runs.
        auto runDML = [&](const TString& query) {
            auto result = kikimr.GetQueryClient().ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        auto runScan = [&](const TString& query) -> TString {
            auto it = kikimr.GetTableClient().StreamExecuteScanQuery(query).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            return StreamResultToYson(it);
        };

        // Two overlapping writes so each shard accumulates several portions and compaction merges
        // them into ngram-indexed portions the reader can skip over.
        runDML(R"(
            $rows = ListMap(ListFromRange(1, 1500001), ($x) -> { RETURN AsStruct($x AS item); });
            UPSERT INTO `/Root/olapStringNgram` (`key`, `value`)
            SELECT CAST(item AS Int32) AS `key`, "value_" || CAST(item + 1 AS String) AS `value` FROM AS_TABLE($rows);
        )");
        runDML(R"(
            $rows = ListMap(ListFromRange(1, 1500001), ($x) -> { RETURN AsStruct($x AS item); });
            UPSERT INTO `/Root/olapStringNgram` (`key`, `value`)
            SELECT CAST(item AS Int32) AS `key`, "value_" || CAST(item AS String) AS `value` FROM AS_TABLE($rows);
        )");
        CompactColumnTable(kikimr, "/Root/olapStringNgram");

        // Correctness: the LIKE select returns the expected row.
        CompareYson(R"([["value_1234567"]])",
            runScan(R"(SELECT `value` FROM `/Root/olapStringNgram` WHERE `value` LIKE "%value_1234567%";)"),
            "unexpected LIKE result over ngram-indexed column");

        // The ngram index must be consulted for a LIKE filter: a substring absent from every row
        // must let the index skip the indexed portions instead of scanning them.
        const ui64 skipBefore = csController->GetIndexesSkippingOnSelect().Val();
        const ui64 approveBefore = csController->GetIndexesApprovedOnSelect().Val();
        CompareYson(R"([[0u]])",
            runScan(R"(SELECT COUNT(*) FROM `/Root/olapStringNgram` WHERE `value` LIKE "%nosuchsubstring%";)"),
            "unexpected count for absent-substring LIKE");
        const ui64 consulted = (csController->GetIndexesSkippingOnSelect().Val() - skipBefore) +
                               (csController->GetIndexesApprovedOnSelect().Val() - approveBefore);
        UNIT_ASSERT_C(consulted > 0, "ngram index idx_ngram was not used for the LIKE select");
    }

    Y_UNIT_TEST(CreateTableWithLocalBloomFilterIndexAndDropIsCorrect, EUseQueryService, ELocalIndexAsSchemeObject) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        const bool LocalIndexAsSchemeObject = (Arg<1>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(LocalIndexAsSchemeObject);

        TKikimrRunner kikimr(settings);

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableCreateBloom`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid),
                INDEX idx_bloom LOCAL USING bloom_filter
                    ON (resource_id)
                    WITH (false_positive_probability = 0.01)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        ExecQuery(kikimr, UseQueryService, "ALTER TABLE `/Root/olapTableCreateBloom` DROP INDEX idx_bloom;");
    }

    Y_UNIT_TEST(CreateTableWithLocalBloomNgramFilterIndexAndDropIsCorrect, EUseQueryService, ELocalIndexAsSchemeObject) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        const bool LocalIndexAsSchemeObject = (Arg<1>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(LocalIndexAsSchemeObject);
        TKikimrRunner kikimr(settings);

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableCreateNgram`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid),
                INDEX idx_ngram LOCAL USING bloom_ngram_filter
                    ON (resource_id)
                    WITH (ngram_size = 3, false_positive_probability = 0.01, case_sensitive = true)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        ExecQuery(kikimr, UseQueryService, "ALTER TABLE `/Root/olapTableCreateNgram` DROP INDEX idx_ngram;");
    }

    Y_UNIT_TEST(ColumnAndIndexEntityIdsDoNotOverlapOnCreate, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalMinMaxIndex(true);
        TKikimrRunner kikimr(settings);

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableEntityIdDisjointCreate`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                payload Utf8,
                PRIMARY KEY (timestamp, uid),
                INDEX idx_bloom LOCAL USING bloom_filter ON (resource_id) WITH (false_positive_probability = 0.01),
                INDEX idx_minmax LOCAL USING min_max ON (payload)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        AssertTableEntityIdsDisjoint(kikimr, "/Root/olapTableEntityIdDisjointCreate", "after CREATE TABLE with indexes");
    }

    Y_UNIT_TEST(ColumnAndIndexEntityIdsDoNotOverlapOnAlter, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        TKikimrRunner kikimr(settings);

        const TString tablePath = "/Root/olapTableEntityIdDisjointAlter";

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableEntityIdDisjointAlter`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapTableEntityIdDisjointAlter` ADD INDEX idx_bloom LOCAL USING bloom_filter
                ON (resource_id) WITH (false_positive_probability = 0.01);
        )");
        AssertTableEntityIdsDisjoint(kikimr, tablePath, "after first ALTER TABLE ADD INDEX");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapTableEntityIdDisjointAlter` ADD INDEX idx_ngram LOCAL USING bloom_ngram_filter
                ON (uid) WITH (ngram_size = 3, false_positive_probability = 0.01);
        )");
        AssertTableEntityIdsDisjoint(kikimr, tablePath, "after second ALTER TABLE ADD INDEX");
    }

    Y_UNIT_TEST(ColumnAndIndexEntityIdsDoNotOverlapOnAlterAfterCreateWithIndexes, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalMinMaxIndex(true);
        TKikimrRunner kikimr(settings);

        const TString tablePath = "/Root/olapTableEntityIdDisjointAlterAfterCreate";

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableEntityIdDisjointAlterAfterCreate`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                payload Utf8,
                PRIMARY KEY (timestamp, uid),
                INDEX idx_bloom LOCAL USING bloom_filter ON (resource_id) WITH (false_positive_probability = 0.01),
                INDEX idx_minmax LOCAL USING min_max ON (payload)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        AssertTableEntityIdsDisjoint(kikimr, tablePath, "after CREATE TABLE with indexes");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapTableEntityIdDisjointAlterAfterCreate` ADD INDEX idx_ngram LOCAL USING bloom_ngram_filter
                ON (uid) WITH (ngram_size = 3, false_positive_probability = 0.01);
        )");

        AssertTableEntityIdsDisjoint(kikimr, tablePath, "after ALTER TABLE ADD INDEX on table created with indexes");
    }

    Y_UNIT_TEST(ColumnAndIndexEntityIdsDoNotOverlapOnAlterAddColumnAfterCreateWithManyIndexes, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalMinMaxIndex(true);
        TKikimrRunner kikimr(settings);

        const TString tablePath = "/Root/olapTableEntityIdDisjointAddColumn";

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableEntityIdDisjointAddColumn`
            (
                timestamp Timestamp NOT NULL,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid),
                INDEX idx_bloom LOCAL USING bloom_filter ON (uid) WITH (false_positive_probability = 0.01),
                INDEX idx_ngram LOCAL USING bloom_ngram_filter ON (uid)
                    WITH (ngram_size = 3, false_positive_probability = 0.01),
                INDEX idx_minmax LOCAL USING min_max ON (uid)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        AssertTableEntityIdsDisjoint(kikimr, tablePath, "after CREATE TABLE with three indexes on two columns");

        ExecQuery(kikimr, UseQueryService,
            "ALTER TABLE `/Root/olapTableEntityIdDisjointAddColumn` ADD COLUMN extra Utf8;");

        auto desc = kikimr.GetTestClient().Ls(tablePath);
        const auto& schema = desc->Record.GetPathDescription().GetColumnTableDescription().GetSchema();
        AssertColumnAndIndexEntityIdsDisjoint(schema, "after ALTER TABLE ADD COLUMN");
        const ui32 extraColumnId = GetColumnIdByName(schema, "extra");
        ui32 maxIndexId = 0;
        for (const auto& index : schema.GetIndexes()) {
            maxIndexId = Max(maxIndexId, index.GetId());
        }
        UNIT_ASSERT_C(extraColumnId > maxIndexId,
            "new column id " << extraColumnId << " must be greater than max index id " << maxIndexId);
    }

    Y_UNIT_TEST(LocalMinMaxIndexCannotBeUsedInTableView, EUseQueryService, ELocalIndexAsSchemeObject) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        const bool LocalIndexAsSchemeObject = (Arg<1>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalMinMaxIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(LocalIndexAsSchemeObject);
        TKikimrRunner kikimr(settings);

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableViewMinMaxIndex`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid),
                INDEX idx_minmax LOCAL USING min_max ON (resource_id)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        auto result = session.ExecuteQuery(
            "SELECT * FROM `/Root/olapTableViewMinMaxIndex` VIEW idx_minmax;",
            NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT(!result.IsSuccess());
    }

    Y_UNIT_TEST(LocalBloomFilterIndexDoesntAllowWrongParametersOnAlter, EUseQueryService, ELocalIndexAsSchemeObject) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        const bool LocalIndexAsSchemeObject = (Arg<1>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalMinMaxIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(LocalIndexAsSchemeObject);

        TKikimrRunner kikimr(settings);

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableViewMinMaxIndex`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid),
                INDEX idx_bloom LOCAL USING bloom_filter ON (resource_id)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        auto result = session.ExecuteQuery(
            "ALTER TABLE `/Root/olapTableViewMinMaxIndex` ALTER INDEX idx_bloom SET (foo = bar);",
            NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT(!result.IsSuccess());
        result = session.ExecuteQuery(
            "ALTER TABLE `/Root/olapTableViewMinMaxIndex` ALTER INDEX idx_bloom SET (ngram_size = 42);",
            NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT(!result.IsSuccess());
    }

    Y_UNIT_TEST(BloomNgramAddIndexThenUpsertIndexChangesFilterParams, EUseQueryService, ELocalIndexAsSchemeObject) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        const bool LocalIndexAsSchemeObject = (Arg<1>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(LocalIndexAsSchemeObject);
        TKikimrRunner kikimr(settings);
        auto& client = kikimr.GetTestClient();

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableBloomNgramAddThenUpsert`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapTableBloomNgramAddThenUpsert`
            ADD INDEX idx_ngram LOCAL USING bloom_ngram_filter
                ON (resource_id)
                WITH (ngram_size = 3, false_positive_probability = 0.01, case_sensitive = true);
        )");

        auto readBloomNGramm = [&](double& fppOut, ui32& filterBytesOut) -> decltype(auto) {
            auto desc = client.Ls("/Root/olapTableBloomNgramAddThenUpsert");
            UNIT_ASSERT_C(desc->Record.GetPathDescription().HasColumnTableDescription(), "expected column table path");
            const auto& schema = desc->Record.GetPathDescription().GetColumnTableDescription().GetSchema();
            for (auto&& idx : schema.GetIndexes()) {
                if (idx.GetName() == "idx_ngram" && idx.HasBloomNGrammFilter()) {
                    const auto& f = idx.GetBloomNGrammFilter();
                    fppOut = f.GetFalsePositiveProbability();
                    filterBytesOut = f.GetFilterSizeBytes();
                    return;
                }
            }

            UNIT_ASSERT_C(false, "idx_ngram with BloomNGrammFilter not found in table schema");
        };

        double fppBefore = 0;
        ui32 filterBytesBefore = 0;
        readBloomNGramm(fppBefore, filterBytesBefore);

        if (LocalIndexAsSchemeObject) {
            // New syntax: ALTER TABLE ADD INDEX with same name triggers upsert
            ExecQuery(kikimr, UseQueryService, R"(
                --!syntax_v1
                ALTER TABLE `/Root/olapTableBloomNgramAddThenUpsert`
                ADD INDEX idx_ngram LOCAL USING bloom_ngram_filter
                    ON (resource_id)
                    WITH (ngram_size = 3, false_positive_probability = 0.05, case_sensitive = true);
            )");
        } else {
            ExecQueryExpectErrorContains(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/olapTableBloomNgramAddThenUpsert` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_ngram, TYPE=BLOOM_NGRAMM_FILTER,
                FEATURES=`{"column_name" : "resource_id", "ngramm_size" : 3, "hashes_count" : 2, "filter_size_bytes" : 4096, "records_count" : 50000, "case_sensitive" : true, "data_extractor" : {"class_name" : "DEFAULT"}, "bits_storage_type": "SIMPLE_STRING"}`);
        )", "cannot switch bloom ngram index from false_positive_probability mode to deprecated sizing");
        }

        double fppAfter = 0;
        ui32 filterBytesAfter = 0;
        readBloomNGramm(fppAfter, filterBytesAfter);

        if (LocalIndexAsSchemeObject) {
            UNIT_ASSERT_C(
                fppBefore != fppAfter || filterBytesBefore != filterBytesAfter,
                TStringBuilder() << "After adding an index with different params, schema should change; before fpp="
                                 << fppBefore << " filter_size_bytes=" << filterBytesBefore << " after fpp=" << fppAfter
                                 << " filter_size_bytes=" << filterBytesAfter);
        } else {
            UNIT_ASSERT_DOUBLES_EQUAL_C(
                fppBefore, fppAfter, 1e-9,
                TStringBuilder() << "Rejected UPSERT_INDEX must not change false_positive_probability; before fpp="
                                 << fppBefore << " after fpp=" << fppAfter);
            UNIT_ASSERT_VALUES_EQUAL_C(
                filterBytesBefore, filterBytesAfter,
                TStringBuilder() << "Rejected UPSERT_INDEX must not change filter_size_bytes; before="
                                 << filterBytesBefore << " after=" << filterBytesAfter);
        }
    }

    Y_UNIT_TEST(BloomNgramIndexCreatedViaAlterObjectWithFalsePositiveProbability, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        TKikimrRunner kikimr(settings);
        auto& client = kikimr.GetTestClient();

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableBloomNgramAlterObjectFpp`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/olapTableBloomNgramAlterObjectFpp` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_ngram, TYPE=BLOOM_NGRAMM_FILTER,
                FEATURES=`{"column_name" : "resource_id", "ngramm_size" : 3, "false_positive_probability" : 0.05, "case_sensitive" : true, "data_extractor" : {"class_name" : "DEFAULT"}, "bits_storage_type": "SIMPLE_STRING"}`);
        )");

        auto desc = client.Ls("/Root/olapTableBloomNgramAlterObjectFpp");
        UNIT_ASSERT_C(desc->Record.GetPathDescription().HasColumnTableDescription(), "expected column table path");
        const auto& schema = desc->Record.GetPathDescription().GetColumnTableDescription().GetSchema();
        bool found = false;
        for (auto&& idx : schema.GetIndexes()) {
            if (idx.GetName() == "idx_ngram" && idx.HasBloomNGrammFilter()) {
                found = true;
                UNIT_ASSERT_DOUBLES_EQUAL_C(idx.GetBloomNGrammFilter().GetFalsePositiveProbability(), 0.05, 1e-9,
                    "false_positive_probability from ALTER OBJECT UPSERT_INDEX FEATURES");
                break;
            }
        }

        UNIT_ASSERT_C(found, "idx_ngram bloom ngram index should appear after UPSERT_INDEX with false_positive_probability");
    }

    Y_UNIT_TEST(BloomNgramAlterObjectUpsertRejectsMixingFppAndFilterSizeBytes, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        TKikimrRunner kikimr(settings);

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableBloomNgramMixFppSize`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        const TString alterMixFilterSize = R"(
            ALTER OBJECT `/Root/olapTableBloomNgramMixFppSize` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_ngram, TYPE=BLOOM_NGRAMM_FILTER,
                FEATURES=`{"column_name" : "resource_id", "ngramm_size" : 3, "false_positive_probability" : 0.05, "filter_size_bytes" : 512, "case_sensitive" : true, "data_extractor" : {"class_name" : "DEFAULT"}, "bits_storage_type": "SIMPLE_STRING"}`);
        )";
        const TString alterMixHashesCount = R"(
            ALTER OBJECT `/Root/olapTableBloomNgramMixFppSize` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_ngram, TYPE=BLOOM_NGRAMM_FILTER,
                FEATURES=`{"column_name" : "resource_id", "ngramm_size" : 3, "false_positive_probability" : 0.05, "hashes_count" : 2, "case_sensitive" : true, "data_extractor" : {"class_name" : "DEFAULT"}, "bits_storage_type": "SIMPLE_STRING"}`);
        )";

        auto assertMixRejected = [&](const TString& alterQuery) {
            ExecQueryExpectErrorContains(kikimr, UseQueryService, alterQuery, "cannot mix");
        };

        assertMixRejected(alterMixFilterSize);
        assertMixRejected(alterMixHashesCount);
    }

    Y_UNIT_TEST(LocalBloomNgramIndexDefaultCaseSensitivePersisted, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(true);
        TKikimrRunner kikimr(settings);

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableNgramDefault`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid),
                INDEX idx_ngram LOCAL USING bloom_ngram_filter
                    ON (resource_id)
                    WITH (ngram_size = 3, false_positive_probability = 0.01)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();
        auto showResult = session.ExecuteQuery(
            "SHOW CREATE TABLE `/Root/olapTableNgramDefault`;",
            NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(showResult.IsSuccess(), showResult.GetIssues().ToString());
        UNIT_ASSERT(!showResult.GetResultSets().empty());
        NYdb::TResultSetParser parser(showResult.GetResultSet(0));
        UNIT_ASSERT_C(parser.TryNextRow(), "SHOW CREATE must return at least one row");
        TString createText = parser.ColumnParser(0).GetOptionalUtf8().value_or("");
        UNIT_ASSERT_C(createText.Contains("INDEX `idx_ngram` LOCAL USING bloom_ngram_filter") ||
            createText.Contains("INDEX idx_ngram LOCAL USING bloom_ngram_filter"),
            "SHOW CREATE should contain idx_ngram bloom ngram filter definition, got: " << createText);
    }

Y_UNIT_TEST(LocalBloomIndexHasNoCaseSensitiveInShowCreate, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        TKikimrRunner kikimr(settings);

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableBloomCaseInsensitive`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid),
                INDEX idx_bloom LOCAL USING bloom_filter
                    ON (resource_id)
                    WITH (false_positive_probability = 0.01)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();
        auto showResult = session.ExecuteQuery(
            "SHOW CREATE TABLE `/Root/olapTableBloomCaseInsensitive`;",
            NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(showResult.IsSuccess(), showResult.GetIssues().ToString());
        UNIT_ASSERT(!showResult.GetResultSets().empty());
        NYdb::TResultSetParser parser(showResult.GetResultSet(0));
        UNIT_ASSERT_C(parser.TryNextRow(), "SHOW CREATE must return at least one row");
        TString createText = parser.ColumnParser(0).GetOptionalUtf8().value_or("");
        UNIT_ASSERT_C(!createText.Contains("case_sensitive"),
            "SHOW CREATE should not contain case_sensitive for bloom filter, got: " << createText);
}

Y_UNIT_TEST(RenameLocalBloomIndex, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        TKikimrRunner kikimr(settings);

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableRenameBloom`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid),
                INDEX idx_bloom LOCAL USING bloom_filter
                    ON (resource_id)
                    WITH (false_positive_probability = 0.01)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        ExecQuery(kikimr, UseQueryService,
            "ALTER TABLE `/Root/olapTableRenameBloom` RENAME INDEX idx_bloom TO idx_bloom_renamed;");

        {
            auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            auto showResult = session.ExecuteQuery(
                "SHOW CREATE TABLE `/Root/olapTableRenameBloom`;",
                NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(showResult.IsSuccess(), showResult.GetIssues().ToString());
            UNIT_ASSERT(!showResult.GetResultSets().empty());
            NYdb::TResultSetParser parser(showResult.GetResultSet(0));
            UNIT_ASSERT_C(parser.TryNextRow(), "SHOW CREATE must return at least one row");
            TString createText = parser.ColumnParser(0).GetOptionalUtf8().value_or("");
            UNIT_ASSERT_C(createText.Contains("idx_bloom_renamed"), "SHOW CREATE should contain renamed index idx_bloom_renamed, got: " << createText);
        }

        ExecQuery(kikimr, UseQueryService, "ALTER TABLE `/Root/olapTableRenameBloom` DROP INDEX idx_bloom_renamed;");
    }

    Y_UNIT_TEST(RenameLocalBloomNgramIndex, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        TKikimrRunner kikimr(settings);

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableRenameNgram`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid),
                INDEX idx_ngram LOCAL USING bloom_ngram_filter
                    ON (resource_id)
                    WITH (ngram_size = 3, false_positive_probability = 0.01)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        ExecQuery(kikimr, UseQueryService,
            "ALTER TABLE `/Root/olapTableRenameNgram` RENAME INDEX idx_ngram TO idx_ngram_renamed;");

        {
            auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            auto showResult = session.ExecuteQuery(
                "SHOW CREATE TABLE `/Root/olapTableRenameNgram`;",
                NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(showResult.IsSuccess(), showResult.GetIssues().ToString());
            UNIT_ASSERT(!showResult.GetResultSets().empty());
            NYdb::TResultSetParser parser(showResult.GetResultSet(0));
            UNIT_ASSERT_C(parser.TryNextRow(), "SHOW CREATE must return at least one row");
            TString createText = parser.ColumnParser(0).GetOptionalUtf8().value_or("");
            UNIT_ASSERT_C(createText.Contains("idx_ngram_renamed"), "SHOW CREATE should contain renamed index idx_ngram_renamed, got: " << createText);
        }

        ExecQuery(kikimr, UseQueryService, "ALTER TABLE `/Root/olapTableRenameNgram` DROP INDEX idx_ngram_renamed;");
    }

    Y_UNIT_TEST(RenameLocalBloomAndBloomNgramIndexes, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        TKikimrRunner kikimr(settings);

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableRenameBoth`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid),
                INDEX idx_bloom LOCAL USING bloom_filter ON (resource_id) WITH (false_positive_probability = 0.01),
                INDEX idx_ngram LOCAL USING bloom_ngram_filter ON (resource_id)
                    WITH (ngram_size = 3, false_positive_probability = 0.01)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        ExecQuery(kikimr, UseQueryService,
            "ALTER TABLE `/Root/olapTableRenameBoth` RENAME INDEX idx_bloom TO bloom_renamed;");
        ExecQuery(kikimr, UseQueryService,
            "ALTER TABLE `/Root/olapTableRenameBoth` RENAME INDEX idx_ngram TO ngram_renamed;");

        {
            auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            auto showResult = session.ExecuteQuery(
                "SHOW CREATE TABLE `/Root/olapTableRenameBoth`;",
                NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(showResult.IsSuccess(), showResult.GetIssues().ToString());
            UNIT_ASSERT(!showResult.GetResultSets().empty());
            NYdb::TResultSetParser parser(showResult.GetResultSet(0));
            UNIT_ASSERT_C(parser.TryNextRow(), "SHOW CREATE must return at least one row");
            TString createText = parser.ColumnParser(0).GetOptionalUtf8().value_or("");
            UNIT_ASSERT_C(createText.Contains("bloom_renamed"), "SHOW CREATE should contain bloom_renamed, got: " << createText);
            UNIT_ASSERT_C(createText.Contains("ngram_renamed"), "SHOW CREATE should contain ngram_renamed, got: " << createText);
        }

        ExecQuery(kikimr, UseQueryService, "ALTER TABLE `/Root/olapTableRenameBoth` DROP INDEX bloom_renamed;");
        ExecQuery(kikimr, UseQueryService, "ALTER TABLE `/Root/olapTableRenameBoth` DROP INDEX ngram_renamed;");
    }

    Y_UNIT_TEST(CheckSchemaChangesDuringTheTime, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        TKikimrRunner kikimr(settings);

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableSchemaChanges`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                message Utf8,
                PRIMARY KEY (timestamp, uid),
                INDEX idx_bloom LOCAL USING bloom_filter ON (resource_id) WITH (false_positive_probability = 0.01),
                INDEX idx_ngram LOCAL USING bloom_ngram_filter ON (resource_id)
                    WITH (ngram_size = 3, false_positive_probability = 0.01)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        // Add column without index
        ExecQuery(kikimr, UseQueryService, "ALTER TABLE `/Root/olapTableSchemaChanges` ADD COLUMN extra Utf8;");

        // Add column with index
        ExecQuery(kikimr, UseQueryService, "ALTER TABLE `/Root/olapTableSchemaChanges` ADD COLUMN filtered_col Utf8;");
        ExecQuery(kikimr, UseQueryService, R"(
            ALTER TABLE `/Root/olapTableSchemaChanges` ADD INDEX idx_extra_bloom LOCAL USING bloom_filter
                ON (filtered_col) WITH (false_positive_probability = 0.01);)");

        // Drop column without index
        ExecQuery(kikimr, UseQueryService, "ALTER TABLE `/Root/olapTableSchemaChanges` DROP COLUMN message;");

        // Drop index then drop column
        ExecQuery(kikimr, UseQueryService, "ALTER TABLE `/Root/olapTableSchemaChanges` DROP INDEX idx_extra_bloom;");
        ExecQuery(kikimr, UseQueryService, "ALTER TABLE `/Root/olapTableSchemaChanges` DROP COLUMN filtered_col;");

        // Verify table is still usable and indexed columns remain
        {
            auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            auto result = session.ExecuteQuery(
                "SELECT COUNT(*) FROM `/Root/olapTableSchemaChanges` WHERE resource_id = 'x';",
                NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(CheckForConflictsWithAlreadyExistingIndices, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        TKikimrRunner kikimr(settings);

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableIndexConflicts`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid),
                INDEX idx_bloom LOCAL USING bloom_filter ON (resource_id) WITH (false_positive_probability = 0.01),
                INDEX idx_ngram LOCAL USING bloom_ngram_filter ON (resource_id)
                    WITH (ngram_size = 3, false_positive_probability = 0.01)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        {
            const TString addDuplicateQuery =
                "ALTER TABLE `/Root/olapTableIndexConflicts` ADD INDEX idx_bloom LOCAL USING bloom_filter "
                "ON (uid) WITH (false_positive_probability = 0.01);";
            if (UseQueryService) {
                auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
                auto result = session.ExecuteQuery(addDuplicateQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
                UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
                const TString issues = result.GetIssues().ToString();
                const bool nameConflict = issues.Contains("idx_bloom") && issues.Contains("duplication");
                const bool incompatibleUpdate = issues.Contains("cannot modify index") || issues.Contains("columns set is different");
                UNIT_ASSERT_C(nameConflict || incompatibleUpdate,
                    "Expected conflict (duplicate name or incompatible update), got: " << issues);
            } else {
                auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
                auto alterResult = session.ExecuteSchemeQuery(addDuplicateQuery).GetValueSync();
                UNIT_ASSERT_VALUES_UNEQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
                const TString issues = alterResult.GetIssues().ToString();
                const bool nameConflict = issues.Contains("idx_bloom") && issues.Contains("duplication");
                const bool incompatibleUpdate = issues.Contains("cannot modify index") || issues.Contains("columns set is different");
                UNIT_ASSERT_C(nameConflict || incompatibleUpdate,
                    "Expected conflict (duplicate name or incompatible update), got: " << issues);
            }
        }

        {
            const TString renameToExistingQuery =
                "ALTER TABLE `/Root/olapTableIndexConflicts` RENAME INDEX idx_ngram TO idx_bloom;";
            if (UseQueryService) {
                auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
                auto result = session.ExecuteQuery(renameToExistingQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
                UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
                UNIT_ASSERT_C(
                    result.GetIssues().ToString().contains("already exists") || result.GetIssues().ToString().contains("idx_bloom"),
                    "Expected conflict message about existing index name, got: " << result.GetIssues().ToString());
            } else {
                auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
                auto alterResult = session.ExecuteSchemeQuery(renameToExistingQuery).GetValueSync();
                UNIT_ASSERT_VALUES_UNEQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
                UNIT_ASSERT_C(
                    alterResult.GetIssues().ToString().contains("already exists") || alterResult.GetIssues().ToString().contains("idx_bloom"),
                    "Expected conflict message about existing index name, got: " << alterResult.GetIssues().ToString());
            }
        }
    }

    // DEPRECATED: old syntax
    Y_UNIT_TEST(LocalBloomNgramIndexDeprecatedSyntaxFilterSizeRecordsCount, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        TKikimrRunner kikimr(settings);

        {
            const TString createWithDeprecatedInNewSyntax = R"(
                --!syntax_v1
                CREATE TABLE `/Root/olapTableNgramDeprecatedInNewSyntax`
                (
                    timestamp Timestamp NOT NULL,
                    resource_id Utf8,
                    uid Utf8 NOT NULL,
                    PRIMARY KEY (timestamp, uid),
                    INDEX idx_ngram LOCAL USING bloom_ngram_filter
                        ON (resource_id)
                        WITH (ngram_size = 3, filter_size_bytes = 512, records_count = 1024, case_sensitive = true)
                )
                PARTITION BY HASH(timestamp, uid)
                WITH (STORE = COLUMN, PARTITION_COUNT = 1))";

            ExecQueryExpectErrorContains(kikimr, UseQueryService, createWithDeprecatedInNewSyntax, "filter_size_bytes");
        }

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableNgramDeprecatedSyntax`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/olapTableNgramDeprecatedSyntax` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_ngram, TYPE=BLOOM_NGRAMM_FILTER,
                FEATURES=`{"column_name" : "resource_id", "ngramm_size" : 3, "filter_size_bytes" : 512, "records_count" : 1024, "case_sensitive" : true}`)
        )");

        ExecQuery(kikimr, UseQueryService, "ALTER TABLE `/Root/olapTableNgramDeprecatedSyntax` DROP INDEX idx_ngram;");
    }

    Y_UNIT_TEST(LocalIndexCannotBeUsedInTableView, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        TKikimrRunner kikimr(settings);

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableViewLocalIndex`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid),
                INDEX idx_ngram LOCAL USING bloom_ngram_filter ON (resource_id)
                    WITH (ngram_size = 3, false_positive_probability = 0.01)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        auto result = session.ExecuteQuery(
            "SELECT * FROM `/Root/olapTableViewLocalIndex` VIEW idx_ngram;",
            NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT(!result.IsSuccess());
    }

    Y_UNIT_TEST(TablesInStore, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapTable();

        ExecQuery(kikimr, UseQueryService,
            R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_ngramm_uid, TYPE=BLOOM_NGRAMM_FILTER,
                    FEATURES=`{"column_name" : "resource_id", "ngramm_size" : 3, "false_positive_probability" : 0.01}`);
                )");
        ExecQuery(kikimr, UseQueryService, TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapStore/olapTableTest`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                level Int32,
                message Utf8,
                new_column1 Uint64,
                PRIMARY KEY (timestamp, uid)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");
    }

    Y_UNIT_TEST(IndexesActualization, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        TKikimrRunner kikimr(settings);

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        csController->SetOverrideMemoryLimitForPortionReading(1e+10);
        csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());

        auto helper = TLocalHelper(kikimr);
        helper.CreateTestOlapTable();
        helper.SetForcedCompaction();
        auto tableClient = kikimr.GetTableClient();

        Tests::NCommon::TLoggerInit(kikimr)
            .SetComponents({ NKikimrServices::TX_COLUMNSHARD }, "CS")
            .SetPriority(NActors::NLog::PRI_DEBUG)
            .Initialize();

        {
            WriteTestData(kikimr, "/Root/olapStore/olapTable", 1000000, 300000000, 10000);
            WriteTestData(kikimr, "/Root/olapStore/olapTable", 1100000, 300100000, 10000);
            WriteTestData(kikimr, "/Root/olapStore/olapTable", 1200000, 300200000, 10000);
            WriteTestData(kikimr, "/Root/olapStore/olapTable", 1300000, 300300000, 10000);
            WriteTestData(kikimr, "/Root/olapStore/olapTable", 1400000, 300400000, 10000);
            WriteTestData(kikimr, "/Root/olapStore/olapTable", 2000000, 200000000, 70000);
            WriteTestData(kikimr, "/Root/olapStore/olapTable", 3000000, 100000000, 110000);
        }
        csController->WaitCompactions(TDuration::Seconds(5));

        ExecQuery(kikimr, UseQueryService,
            TStringBuilder() << R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_uid, TYPE=BLOOM_FILTER,
                    FEATURES=`{"column_name" : "uid", "false_positive_probability" : 0.01}`);
                )");
        ExecQuery(kikimr, UseQueryService,
            TStringBuilder() << R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_resource_id, TYPE=BLOOM_FILTER,
                    FEATURES=`{"column_name" : "resource_id", "false_positive_probability" : 0.05}`);
                )");
        ExecQuery(kikimr, UseQueryService,
            TStringBuilder() << "ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_OPTIONS, SCHEME_NEED_ACTUALIZATION=`true`);");
        csController->WaitActualization(TDuration::Seconds(30), /*waitWrites=*/true);
        // Make the just-actualized portions (with index data) visible to the following scan.
        AdvancePlanStep(kikimr);
        {
            auto it = tableClient
                          .StreamExecuteScanQuery(R"(
                --!syntax_v1

                SELECT
                    COUNT(*)
                FROM `/Root/olapStore/olapTable`
                WHERE uid = '222'
            )")
                          .GetValueSync();
            //                WHERE ((resource_id = '2' AND level = 222222) OR (resource_id = '1' AND level = 111111) OR (resource_id LIKE '%11dd%')) AND uid = '222'

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            CompareYson(result, R"([[0u;]])");
            YDB_LOG_VERIFY(csController->GetIndexesSkippedNoData().Val() == 0);
            YDB_LOG_VERIFY(csController->GetIndexesApprovedOnSelect().Val() < csController->GetIndexesSkippingOnSelect().Val(),
                {"approve", csController->GetIndexesApprovedOnSelect().Val()},
                {"skip", csController->GetIndexesSkippingOnSelect().Val()});
        }
    }

    Y_UNIT_TEST(CountMinSketchIndex, EUseQueryService, ELocalIndexAsSchemeObject) {
        const bool useQueryService = (Arg<0>() == EUseQueryService::QueryService);
        const bool localIndexAsSchemeObject = (Arg<1>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = TKikimrSettings()
            .SetColumnShardAlterObjectEnabled(true)
            .SetWithSampleTables(false);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(localIndexAsSchemeObject);
        TKikimrRunner kikimr(settings);

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());

        TLocalHelper(kikimr).CreateTestOlapStandaloneTable();
        auto tableClient = kikimr.GetTableClient();
        auto& client = kikimr.GetTestClient();

        Tests::NCommon::TLoggerInit(kikimr)
            .SetComponents({ NKikimrServices::TX_COLUMNSHARD }, "CS")
            .SetPriority(NActors::NLog::PRI_DEBUG)
            .Initialize();

        ExecQuery(kikimr, useQueryService,
            TStringBuilder() << R"(ALTER OBJECT `/Root/olapTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=cms_ts, TYPE=COUNT_MIN_SKETCH,
                    FEATURES=`{"column_names" : ["timestamp"]}`);
                )");
        ExecQuery(kikimr, useQueryService,
            TStringBuilder() << R"(ALTER OBJECT `/Root/olapTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=cms_res_id, TYPE=COUNT_MIN_SKETCH,
                    FEATURES=`{"column_names" : ['resource_id']}`);
                )");
        ExecQuery(kikimr, useQueryService,
            TStringBuilder() << R"(ALTER OBJECT `/Root/olapTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=cms_uid, TYPE=COUNT_MIN_SKETCH,
                    FEATURES=`{"column_names" : ['uid']}`);
                )");
        ExecQuery(kikimr, useQueryService,
            TStringBuilder() << R"(ALTER OBJECT `/Root/olapTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=cms_level, TYPE=COUNT_MIN_SKETCH,
                    FEATURES=`{"column_names" : ['level']}`);
                )");
        ExecQuery(kikimr, useQueryService,
            TStringBuilder() << R"(ALTER OBJECT `/Root/olapTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=cms_message, TYPE=COUNT_MIN_SKETCH,
                    FEATURES=`{"column_names" : ['message']}`);
                )");

        WriteTestData(kikimr, "/Root/olapTable", 1000000, 300000000, 40000);
        WriteTestData(kikimr, "/Root/olapTable", 1100000, 300100000, 40000);
        WriteTestData(kikimr, "/Root/olapTable", 1200000, 300200000, 40000);
        WriteTestData(kikimr, "/Root/olapTable", 1300000, 300300000, 40000);
        WriteTestData(kikimr, "/Root/olapTable", 1400000, 300400000, 40000);
        WriteTestData(kikimr, "/Root/olapTable", 2000000, 200000000, 280000);
        // At least 11 writes with intersecting ranges are necessary to perform at least one tiling compaction.
        for (int i = 0; i < 11; i++) {
            WriteTestData(kikimr, "/Root/olapTable", 3000000, 100000000, 440000);
        }

        csController->WaitActualization(TDuration::Seconds(10));

        {
            auto res = client.Ls("/Root/olapTable");
            auto description = res->Record.GetPathDescription().GetColumnTableDescription();
            auto indexes = description.GetSchema().GetIndexes();
            UNIT_ASSERT(indexes.size() == 5);

            std::unordered_set<TString> indexNames{ "cms_ts", "cms_res_id", "cms_uid", "cms_level", "cms_message" };
            for (const auto& i : indexes) {
                UNIT_ASSERT(i.GetClassName() == "COUNT_MIN_SKETCH");
                UNIT_ASSERT(indexNames.erase(i.GetName()));
            }
            UNIT_ASSERT(indexNames.empty());
        }

    }

    Y_UNIT_TEST(SchemeActualizationOnceOnStart, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));

        TLocalHelper(kikimr).CreateTestOlapTable();
        auto tableClient = kikimr.GetTableClient();

        std::vector<TString> uids;
        std::vector<TString> resourceIds;
        std::vector<ui32> levels;

        {
            WriteTestData(kikimr, "/Root/olapStore/olapTable", 1000000, 300000000, 10000);
            WriteTestData(kikimr, "/Root/olapStore/olapTable", 1100000, 300100000, 10000);

            const auto filler = [&](const ui32 startRes, const ui32 startUid, const ui32 count) {
                for (ui32 i = 0; i < count; ++i) {
                    uids.emplace_back("uid_" + ::ToString(startUid + i));
                    resourceIds.emplace_back(::ToString(startRes + i));
                    levels.emplace_back(i % 5);
                }
            };

            filler(1000000, 300000000, 10000);
            filler(1100000, 300100000, 10000);
        }
        const ui64 initCount = csController->GetActualizationRefreshSchemeCount().Val();
        YDB_LOG_VERIFY(initCount == 3,
            {"startedValue", initCount});

        for (ui32 i = 0; i < 10; ++i) {
            ExecQuery(kikimr, UseQueryService,
                TStringBuilder() << "ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_OPTIONS, SCHEME_NEED_ACTUALIZATION=`true`);");
        }
        const ui64 updatesCount = csController->GetActualizationRefreshSchemeCount().Val();
        YDB_LOG_VERIFY(updatesCount == 30 + initCount,
            {"afterModification", updatesCount});

        for (auto&& i : csController->GetShardActualIds()) {
            kikimr.GetTestServer().GetRuntime()->Send(
                MakePipePerNodeCacheID(false), NActors::TActorId(), new TEvPipeCache::TEvForward(new TEvents::TEvPoisonPill(), i, false));
        }

        {
            auto it = tableClient
                          .StreamExecuteScanQuery(R"(
                --!syntax_v1
                SELECT
                    COUNT(*)
                FROM `/Root/olapStore/olapTable`
            )")
                          .GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            Cout << result << Endl;
            CompareYson(result, R"([[20000u;]])");
        }

        YDB_LOG_VERIFY(updatesCount + 3 ==
            (ui64)csController->GetActualizationRefreshSchemeCount().Val(),
            {"updates", updatesCount},
            {"count", csController->GetActualizationRefreshSchemeCount().Val()});
    }

    class TTestIndexesScenario {
    private:
        TKikimrSettings Settings;
        std::unique_ptr<TKikimrRunner> Kikimr;
        YDB_ACCESSOR(TString, StorageId, "__DEFAULT");

        ui64 SkipStart = 0;
        ui64 NoDataStart = 0;
        ui64 ApproveStart = 0;

        template <class TController>
        void ResetZeroLevel(TController& g) {
            SkipStart = g->GetIndexesSkippingOnSelect().Val();
            ApproveStart = g->GetIndexesApprovedOnSelect().Val();
            NoDataStart = g->GetIndexesSkippedNoData().Val();
        }

        void ExecuteSQL(const TString& text, const TString& expectedResult) const {
            auto tableClient = Kikimr->GetTableClient();
            auto it = tableClient.StreamExecuteScanQuery(text).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            CompareYson(result, expectedResult);
        }

    public:
        TTestIndexesScenario& Initialize() {
            Settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
            Settings.AppConfig.MutableColumnShardConfig()->SetReaderClassName("SIMPLE");
            Kikimr = std::make_unique<TKikimrRunner>(Settings);
            return *this;
        }

        void ExecuteSkipIndexesScenario() {
            auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NOlap::TWaitCompactionController>();
            csController->SetOverrideMemoryLimitForPortionReading(1e+10);
            csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());
            TLocalHelper(*Kikimr).CreateTestOlapTable();
            auto tableClient = Kikimr->GetTableClient();


            Tests::NCommon::TLoggerInit(*Kikimr)
                .SetComponents({ NKikimrServices::KQP_RESOURCE_MANAGER, NKikimrServices::TX_COLUMNSHARD }, "CS")
                .SetPriority(NActors::NLog::PRI_ERROR)
                .Initialize();


            {
                auto alterQuery =
                    TStringBuilder() <<
                    R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_OPTIONS, `COMPACTION_PLANNER.CLASS_NAME`=`lc-buckets`, `COMPACTION_PLANNER.FEATURES`=`
                  {"levels" : [{"class_name" : "Zero", "portions_live_duration" : "10s", "expected_blobs_size" : 2048000, "portions_count_available" : 1},
                               {"class_name" : "Zero"}]}`);
                )";
                auto session = tableClient.CreateSession().GetValueSync().GetSession();
                auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
            }
            {
                auto alterQuery =
                    TStringBuilder() << Sprintf(
                        R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_uid, TYPE=BLOOM_FILTER,
                    FEATURES=`{"column_name" : "uid", "false_positive_probability" : 0.01, "storage_id" : "%s"}`);
                )",
                        StorageId.data());
                auto session = tableClient.CreateSession().GetValueSync().GetSession();
                auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
            }
            {
                auto alterQuery = R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_ngramm_uid, TYPE=BLOOM_NGRAMM_FILTER,
                    FEATURES=`{"column_name" : "resource_id", "ngramm_size" : 3, "false_positive_probability" : 0.01}`);
                )";
                auto session = tableClient.CreateSession().GetValueSync().GetSession();
                auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
            }
            {
                auto alterQuery =
                    TStringBuilder() << Sprintf(
                        R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_resource_id, TYPE=BLOOM_FILTER,
                    FEATURES=`{"column_name" : "resource_id", "false_positive_probability" : 0.05, "storage_id" : "%s"}`);
                )",
                        StorageId.data());
                auto session = tableClient.CreateSession().GetValueSync().GetSession();
                auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
            }

            std::vector<TString> uids;
            std::vector<TString> resourceIds;
            std::vector<ui32> levels;

            {
                WriteTestData(*Kikimr, "/Root/olapStore/olapTable", 1000000, 300000000, 10000);
                WriteTestData(*Kikimr, "/Root/olapStore/olapTable", 1100000, 300100000, 10000);
                WriteTestData(*Kikimr, "/Root/olapStore/olapTable", 1200000, 300200000, 10000);
                WriteTestData(*Kikimr, "/Root/olapStore/olapTable", 1300000, 300300000, 10000);
                WriteTestData(*Kikimr, "/Root/olapStore/olapTable", 1400000, 300400000, 10000);
                WriteTestData(*Kikimr, "/Root/olapStore/olapTable", 2000000, 200000000, 70000);
                WriteTestData(*Kikimr, "/Root/olapStore/olapTable", 3000000, 100000000, 110000);

                const auto filler = [&](const ui32 startRes, const ui32 startUid, const ui32 count) {
                    for (ui32 i = 0; i < count; ++i) {
                        uids.emplace_back("uid_" + ::ToString(startUid + i));
                        resourceIds.emplace_back(::ToString(startRes + i));
                        levels.emplace_back(i % 5);
                    }
                };

                filler(1000000, 300000000, 10000);
                filler(1100000, 300100000, 10000);
                filler(1200000, 300200000, 10000);
                filler(1300000, 300300000, 10000);
                filler(1400000, 300400000, 10000);
                filler(2000000, 200000000, 70000);
                filler(3000000, 100000000, 110000);
            }

            ExecuteSQL(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
                SELECT COUNT(*) FROM `/Root/olapStore/olapTable`)", "[[230000u;]]");

            YDB_LOG_VERIFY(csController->GetIndexesSkippedNoData().Val() == 0,
                {"val", csController->GetIndexesSkippedNoData().Val()});
            YDB_LOG_VERIFY(csController->GetIndexesSkippingOnSelect().Val() == 0);
            YDB_LOG_VERIFY(csController->GetIndexesApprovedOnSelect().Val() == 0);
            csController->WaitCompactions(TDuration::Seconds(5));
            // The dynamic ngram filter sizing may shift one extra control compaction depending on storage layout
            YDB_LOG_VERIFY(3 <= csController->GetCompactionStartedCounter().Val() &&
                csController->GetCompactionStartedCounter().Val() <= 5,
                {"count", csController->GetCompactionStartedCounter().Val()});

            {
                ExecuteSQL(R"(
                    PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
                    SELECT COUNT(*)
                    FROM `/Root/olapStore/olapTable`
                    WHERE resource_id LIKE '%110a151' AND resource_id LIKE '110a%' AND resource_id LIKE '%dd%')",
                    "[[0u;]]");
                YDB_LOG_VERIFY(csController->GetIndexesSkippedNoData().Val() == 0,
                    {"val", csController->GetIndexesSkippedNoData().Val()});
                YDB_LOG_VERIFY(!csController->GetIndexesApprovedOnSelect().Val());
                YDB_LOG_VERIFY(csController->GetIndexesSkippingOnSelect().Val());
            }
            {
                ResetZeroLevel(csController);
                ExecuteSQL(R"(
                    PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
                    SELECT COUNT(*)
                    FROM `/Root/olapStore/olapTable`
                    WHERE resource_id LIKE '%110a151%')",
                    "[[0u;]]");
                YDB_LOG_VERIFY(csController->GetIndexesSkippedNoData().Val() == 0,
                    {"val", csController->GetIndexesSkippedNoData().Val()});
                YDB_LOG_VERIFY(!csController->GetIndexesApprovedOnSelect().Val());
                YDB_LOG_VERIFY(csController->GetIndexesSkippingOnSelect().Val() - SkipStart >= 3);
            }
            {
                ResetZeroLevel(csController);
                ExecuteSQL(R"(
                    PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
                    SELECT COUNT(*)
                    FROM `/Root/olapStore/olapTable`
                    WHERE ((resource_id = '2' AND level = 222222) OR (resource_id = '1' AND level = 111111) OR (resource_id LIKE '%11dd%')) AND uid = '222')",
                    "[[0u;]]");

                YDB_LOG_VERIFY(csController->GetIndexesSkippedNoData().Val() == 0,
                    {"val", csController->GetIndexesSkippedNoData().Val()});
                YDB_LOG_VERIFY(csController->GetIndexesApprovedOnSelect().Val() - ApproveStart < csController->GetIndexesSkippingOnSelect().Val() - SkipStart);
            }
            constexpr std::string_view enablePushdownOlapAggregation = R"(PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";)";
            {
                ResetZeroLevel(csController);
                ui32 requestsCount = 100;
                for (ui32 i = 0; i < requestsCount; ++i) {
                    const ui32 idx = RandomNumber<ui32>(uids.size());
                    const auto query = [&](const TString& res, const TString& uid, const ui32 level) {
                        TStringBuilder sb;
                        sb << enablePushdownOlapAggregation << Endl;
                        sb << "SELECT COUNT(*) FROM `/Root/olapStore/olapTable`" << Endl;
                        sb << "WHERE(" << Endl;
                        sb << "resource_id = '" << res << "' AND" << Endl;
                        sb << "uid= '" << uid << "' AND" << Endl;
                        sb << "level= " << level << Endl;
                        sb << ")";
                        return sb;
                    };
                    ExecuteSQL(query(resourceIds[idx], uids[idx], levels[idx]), "[[1u;]]");
                }
                YDB_LOG_VERIFY((csController->GetIndexesApprovedOnSelect().Val() - ApproveStart) * 0.3 < csController->GetIndexesSkippingOnSelect().Val() - SkipStart,
                    {"approved", csController->GetIndexesApprovedOnSelect().Val() - ApproveStart},
                    {"skipped", csController->GetIndexesSkippingOnSelect().Val() - SkipStart});
            }
            {
                ResetZeroLevel(csController);
                ui32 requestsCount = 300;
                for (ui32 i = 0; i < requestsCount; ++i) {
                    const ui32 idx = RandomNumber<ui32>(uids.size());
                    const auto query = [&](const TString& res) {
                        TStringBuilder sb;
                        sb << enablePushdownOlapAggregation << Endl;
                        sb << "SELECT COUNT(*) FROM `/Root/olapStore/olapTable`" << Endl;
                        sb << "WHERE" << Endl;
                        sb << "resource_id LIKE '%" << res << "%'" << Endl;
                        return sb;
                    };
                    ExecuteSQL(query(resourceIds[idx]), "[[1u;]]");
                }
//                AFL_VERIFY(csController->GetIndexesSkippingOnSelect().Val() - SkipStart)(
//                    "approved", csController->GetIndexesApprovedOnSelect().Val() - ApproveStart)(
//                    "skipped", csController->GetIndexesSkippingOnSelect().Val() - SkipStart);
            }
            {
                ResetZeroLevel(csController);
                ui32 requestsCount = 300;
                for (ui32 i = 0; i < requestsCount; ++i) {
                    const ui32 idx = RandomNumber<ui32>(uids.size());
                    const auto query = [&](const TString& res) {
                        TStringBuilder sb;
                        sb << enablePushdownOlapAggregation << Endl;
                        sb << "SELECT COUNT(*) FROM `/Root/olapStore/olapTable`" << Endl;
                        sb << "WHERE" << Endl;
                        sb << "resource_id LIKE '" << res << "%'" << Endl;
                        return sb;
                    };
                    ExecuteSQL(query(resourceIds[idx]), "[[1u;]]");
                }
//                AFL_VERIFY(csController->GetIndexesSkippingOnSelect().Val() - SkipStart)(
//                    "approved", csController->GetIndexesApprovedOnSelect().Val() - ApproveStart)(
//                    "skipped", csController->GetIndexesSkippingOnSelect().Val() - SkipStart);
            }
            {
                ResetZeroLevel(csController);
                ui32 requestsCount = 300;
                for (ui32 i = 0; i < requestsCount; ++i) {
                    const ui32 idx = RandomNumber<ui32>(uids.size());
                    const auto query = [&](const TString& res) {
                        TStringBuilder sb;
                        sb << enablePushdownOlapAggregation << Endl;
                        sb << "SELECT COUNT(*) FROM `/Root/olapStore/olapTable`" << Endl;
                        sb << "WHERE" << Endl;
                        sb << "resource_id LIKE '%" << res << "'" << Endl;
                        return sb;
                    };
                    ExecuteSQL(query(resourceIds[idx]), "[[1u;]]");
                }
//                AFL_VERIFY(csController->GetIndexesSkippingOnSelect().Val() - SkipStart)(
//                    "approved", csController->GetIndexesApprovedOnSelect().Val() - ApproveStart)(
//                    "skipped", csController->GetIndexesSkippingOnSelect().Val() - SkipStart);
            }
        }

        void ExecuteAddColumnWithIndexesScenario() {
            auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NOlap::TWaitCompactionController>();
            csController->SetOverrideMemoryLimitForPortionReading(1e+10);
            csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());
            csController->SetCompactionControl(NYDBTest::EOptimizerCompactionWeightControl::Disable);
            TLocalHelper(*Kikimr).CreateTestOlapStandaloneTable();
            auto tableClient = Kikimr->GetTableClient();

            WriteTestData(*Kikimr, "/Root/olapTable", 1000000, 300000000, 10000);
            WriteTestData(*Kikimr, "/Root/olapTable", 1100000, 300100000, 10000);
            WriteTestData(*Kikimr, "/Root/olapTable", 1200000, 300200000, 10000);
            WriteTestData(*Kikimr, "/Root/olapTable", 1300000, 300300000, 10000);
            WriteTestData(*Kikimr, "/Root/olapTable", 1400000, 300400000, 10000);
            WriteTestData(*Kikimr, "/Root/olapTable", 2000000, 200000000, 70000);
            WriteTestData(*Kikimr, "/Root/olapTable", 3000000, 100000000, 110000);

            {
                auto alterQuery =
                    TStringBuilder() <<
                    R"(ALTER TABLE `/Root/olapTable` ADD COLUMN checkIndexesColumn Utf8;)";
                auto session = tableClient.CreateSession().GetValueSync().GetSession();
                auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
            }
            {
                auto alterQuery =
                    TStringBuilder() <<
                    R"(
                    ALTER OBJECT `/Root/olapTable`
                    (TYPE TABLE)
                    SET (ACTION=UPSERT_INDEX, NAME=index_ngramm_checkIndexesColumn, TYPE=BLOOM_NGRAMM_FILTER,
                        FEATURES=`{"column_name" : "checkIndexesColumn", "ngramm_size" : 3, "false_positive_probability" : 0.01,
                                    "case_sensitive" : false,
                                    "data_extractor" : {"class_name" : "DEFAULT"}, "bits_storage_type": "SIMPLE_STRING"}`);
                    )";
                auto session = tableClient.CreateSession().GetValueSync().GetSession();
                auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
            }

            {
                auto alterQuery =
                    TStringBuilder() <<
                    R"(ALTER OBJECT `/Root/olapTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `COMPACTION_PLANNER.CLASS_NAME`=`lc-buckets`, `COMPACTION_PLANNER.FEATURES`=`
                  {"levels" : [{"class_name" : "Zero", "portions_live_duration" : "10s", "expected_blobs_size" : 2048000, "portions_count_available" : 1},
                               {"class_name" : "Zero"}]}`);
                )";
                auto session = tableClient.CreateSession().GetValueSync().GetSession();
                auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
            }

            csController->SetCompactionControl(NYDBTest::EOptimizerCompactionWeightControl::Force);
            UNIT_ASSERT(csController->WaitCompactions(TDuration::Seconds(15)));

            {
                ExecuteSQL(R"(
                PRAGMA OptimizeSimpleILIKE;
                PRAGMA AnsiLike;
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
                    SELECT COUNT(*)
                    FROM `/Root/olapTable`
                    WHERE checkIndexesColumn = "5")",
                    "[[0u;]]");
                UNIT_ASSERT_VALUES_EQUAL(csController->GetIndexesApprovedOnSelect().Val(), 0);
            }
        }


        void ExecuteDifferentConfigurationScenarios(const TString& indexesConfig, const TString& like) {
            auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NOlap::TWaitCompactionController>();
            csController->SetOverrideMemoryLimitForPortionReading(1e+10);
            csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());
            csController->SetCompactionControl(NYDBTest::EOptimizerCompactionWeightControl::Disable);
            TLocalHelper(*Kikimr).CreateTestOlapTable();
            auto tableClient = Kikimr->GetTableClient();

            {
                auto alterQuery =
                    TStringBuilder() <<
                    R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_OPTIONS, `COMPACTION_PLANNER.CLASS_NAME`=`lc-buckets`, `COMPACTION_PLANNER.FEATURES`=`
                  {"levels" : [{"class_name" : "Zero", "portions_live_duration" : "10s", "expected_blobs_size" : 2048000, "portions_count_available" : 1},
                               {"class_name" : "Zero"}]}`);
                )";
                auto session = tableClient.CreateSession().GetValueSync().GetSession();
                auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
            }
            {
                auto alterQuery =
                    TStringBuilder() << Sprintf(
                        R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_uid, TYPE=BLOOM_FILTER,
                    FEATURES=`{"column_name" : "uid", "false_positive_probability" : 0.01, "storage_id" : "%s"}`);
                )",
                        StorageId.data());
                auto session = tableClient.CreateSession().GetValueSync().GetSession();
                auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
            }
            {
                auto alterQuery = indexesConfig;
                auto session = tableClient.CreateSession().GetValueSync().GetSession();
                auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
            }
            {
                auto alterQuery =
                    TStringBuilder() << Sprintf(
                        R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_resource_id, TYPE=BLOOM_FILTER,
                    FEATURES=`{"column_name" : "resource_id", "false_positive_probability" : 0.05, "storage_id" : "%s"}`);
                )",
                        StorageId.data());
                auto session = tableClient.CreateSession().GetValueSync().GetSession();
                auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
            }

            std::vector<TString> uids;
            std::vector<TString> resourceIds;
            std::vector<ui32> levels;

            {
                WriteTestData(*Kikimr, "/Root/olapStore/olapTable", 1000000, 300000000, 10000);
                WriteTestData(*Kikimr, "/Root/olapStore/olapTable", 1100000, 300100000, 10000);
                WriteTestData(*Kikimr, "/Root/olapStore/olapTable", 1200000, 300200000, 10000);
                WriteTestData(*Kikimr, "/Root/olapStore/olapTable", 1300000, 300300000, 10000);
                WriteTestData(*Kikimr, "/Root/olapStore/olapTable", 1400000, 300400000, 10000);
                WriteTestData(*Kikimr, "/Root/olapStore/olapTable", 2000000, 200000000, 70000);
                WriteTestData(*Kikimr, "/Root/olapStore/olapTable", 3000000, 100000000, 110000);

                const auto filler = [&](const ui32 startRes, const ui32 startUid, const ui32 count) {
                    for (ui32 i = 0; i < count; ++i) {
                        uids.emplace_back("uid_" + ::ToString(startUid + i));
                        resourceIds.emplace_back(::ToString(startRes + i));
                        levels.emplace_back(i % 5);
                    }
                };

                filler(1000000, 300000000, 10000);
                filler(1100000, 300100000, 10000);
                filler(1200000, 300200000, 10000);
                filler(1300000, 300300000, 10000);
                filler(1400000, 300400000, 10000);
                filler(2000000, 200000000, 70000);
                filler(3000000, 100000000, 110000);
            }

            ExecuteSQL(R"(
                PRAGMA OptimizeSimpleILIKE;
                PRAGMA AnsiLike;
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
                SELECT COUNT(*) FROM `/Root/olapStore/olapTable`)", "[[230000u;]]");

            YDB_LOG_VERIFY(csController->GetIndexesSkippedNoData().Val() == 0,
                {"val", csController->GetIndexesSkippedNoData().Val()});
            csController->SetCompactionControl(NYDBTest::EOptimizerCompactionWeightControl::Force);
            UNIT_ASSERT(csController->WaitCompactions(TDuration::Seconds(30), 3));

            {
                ExecuteSQL(R"(
                PRAGMA OptimizeSimpleILIKE;
                PRAGMA AnsiLike;
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
                    SELECT COUNT(*)
                    FROM `/Root/olapStore/olapTable`
                    WHERE resource_id )" + like + R"( '%110a151' AND resource_id )" + like + R"( '110a%' AND resource_id )" + like + R"( '%dd%')",
                    "[[0u;]]");
                YDB_LOG_VERIFY(csController->GetIndexesSkippedNoData().Val() == 0,
                    {"val", csController->GetIndexesSkippedNoData().Val()});
            }
            {
                ResetZeroLevel(csController);
                ExecuteSQL(R"(
                PRAGMA OptimizeSimpleILIKE;
                PRAGMA AnsiLike;
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
                    SELECT COUNT(*)
                    FROM `/Root/olapStore/olapTable`
                    WHERE resource_id )" + like + R"( '%110a151%')",
                    "[[0u;]]");
                YDB_LOG_VERIFY(csController->GetIndexesSkippedNoData().Val() == 0,
                    {"val", csController->GetIndexesSkippedNoData().Val()});
            }
            {
                ResetZeroLevel(csController);
                ExecuteSQL(R"(
                PRAGMA OptimizeSimpleILIKE;
                PRAGMA AnsiLike;
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
                    SELECT COUNT(*)
                    FROM `/Root/olapStore/olapTable`
                    WHERE ((resource_id = '2' AND level = 222222) OR (resource_id = '1' AND level = 111111) OR (resource_id )" + like + R"( '%11dd%')) AND uid = '222')",
                    "[[0u;]]");

                YDB_LOG_VERIFY(csController->GetIndexesSkippedNoData().Val() == 0,
                    {"val", csController->GetIndexesSkippedNoData().Val()});
                YDB_LOG_VERIFY(csController->GetIndexesApprovedOnSelect().Val() - ApproveStart < csController->GetIndexesSkippingOnSelect().Val() - SkipStart);
            }
            constexpr std::string_view enablePushdownOlapAggregation = R"(
                PRAGMA OptimizeSimpleILIKE;
                PRAGMA AnsiLike;
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";)";
            {
                ResetZeroLevel(csController);
                ui32 requestsCount = 10;
                for (ui32 i = 0; i < requestsCount; ++i) {
                    const ui32 idx = RandomNumber<ui32>(uids.size());
                    const auto query = [&](const TString& res, const TString& uid, const ui32 level) {
                        TStringBuilder sb;
                        sb << enablePushdownOlapAggregation << Endl;
                        sb << "SELECT COUNT(*) FROM `/Root/olapStore/olapTable`" << Endl;
                        sb << "WHERE(" << Endl;
                        sb << "resource_id = '" << res << "' AND" << Endl;
                        sb << "uid= '" << uid << "' AND" << Endl;
                        sb << "level= " << level << Endl;
                        sb << ")";
                        return sb;
                    };
                    ExecuteSQL(query(resourceIds[idx], uids[idx], levels[idx]), "[[1u;]]");
                }
            }
            {
                ResetZeroLevel(csController);
                ui32 requestsCount = 10;
                for (ui32 i = 0; i < requestsCount; ++i) {
                    const ui32 idx = RandomNumber<ui32>(uids.size());
                    const auto query = [&](const TString& res) {
                        TStringBuilder sb;
                        sb << enablePushdownOlapAggregation << Endl;
                        sb << "SELECT COUNT(*) FROM `/Root/olapStore/olapTable`" << Endl;
                        sb << "WHERE" << Endl;
                        sb << "resource_id " << like << " '%" << res << "%'" << Endl;
                        return sb;
                    };
                    ExecuteSQL(query(resourceIds[idx]), "[[1u;]]");
                }
            }
            {
                ResetZeroLevel(csController);
                ui32 requestsCount = 10;
                for (ui32 i = 0; i < requestsCount; ++i) {
                    const ui32 idx = RandomNumber<ui32>(uids.size());
                    const auto query = [&](const TString& res) {
                        TStringBuilder sb;
                        sb << enablePushdownOlapAggregation << Endl;
                        sb << "SELECT COUNT(*) FROM `/Root/olapStore/olapTable`" << Endl;
                        sb << "WHERE" << Endl;
                        sb << "resource_id " << like << " '" << res << "%'" << Endl;
                        return sb;
                    };
                    ExecuteSQL(query(resourceIds[idx]), "[[1u;]]");
                }
            }
            {
                ResetZeroLevel(csController);
                ui32 requestsCount = 10;
                for (ui32 i = 0; i < requestsCount; ++i) {
                    const ui32 idx = RandomNumber<ui32>(uids.size());
                    const auto query = [&](const TString& res) {
                        TStringBuilder sb;
                        sb << enablePushdownOlapAggregation << Endl;
                        sb << "SELECT COUNT(*) FROM `/Root/olapStore/olapTable`" << Endl;
                        sb << "WHERE" << Endl;
                        sb << "resource_id " << like << " '%" << res << "'" << Endl;
                        return sb;
                    };
                    ExecuteSQL(query(resourceIds[idx]), "[[1u;]]");
                }
            }
        }
    };

    Y_UNIT_TEST(IndexesInBS) {
        TTestIndexesScenario().SetStorageId("__DEFAULT").Initialize().ExecuteSkipIndexesScenario();
    }

    Y_UNIT_TEST(IndexesInLocalMetadata) {
        TTestIndexesScenario().SetStorageId("__LOCAL_METADATA").Initialize().ExecuteSkipIndexesScenario();
    }

    Y_UNIT_TEST(CheckCompactionFailingOnIndexes) {
        TTestIndexesScenario().SetStorageId("__DEFAULT").Initialize().ExecuteAddColumnWithIndexesScenario();
    }

    // https://github.com/ydb-platform/ydb/issues/26854: general compaction crashed on
    // verification=checkRecordsCount == recordsCount because the ngramm index got no data for its column.
    // The zero level compacts by portions_count_available and a 1s portions_live_duration instead of the
    // ticket's 180s, which a test cannot wait for. `message` is added after the data is written: bulk upsert
    // (that is what `ydb import file json` does) demands every column, so a column with no data in the
    // merged portions can only appear through a schema change.
    TString scriptCompactionWithoutIndexColumnDataHead = R"(
        STOP_COMPACTION
        ------
        SCHEMA:
        CREATE TABLE `/Root/test_table_hang` (
            timestamp Timestamp NOT NULL,
            resource_type Utf8 NOT NULL,
            resource_id Utf8 NOT NULL,
            stream_name Utf8 NOT NULL,
            partition Uint32 NOT NULL,
            offset Uint64 NOT NULL,
            index Uint32 NOT NULL,
            level Int32,
            json_payload JsonDocument,
            ingested_at Timestamp,
            saved_at Timestamp,
            request_id Utf8,
            PRIMARY KEY (timestamp, resource_type, resource_id, stream_name, partition, offset, index)
        ) PARTITION BY HASH (timestamp, partition, offset, index)
        WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/test_table_hang` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS,
           `COMPACTION_PLANNER.CLASS_NAME`=`lc-buckets`, `COMPACTION_PLANNER.FEATURES`=`{"levels": [
           {"class_name": "Zero", "portions_count_limit": 20000000, "expected_blobs_size": 1048576, "portions_live_duration": "1s", "portions_count_available": 1},
           {"class_name": "Zero", "portions_count_limit": 20000000, "expected_blobs_size": 1048576},
           {"class_name": "Zero", "portions_count_limit": 20000000, "expected_blobs_size": 2097152}
        ]}`);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/test_table_hang` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=json_payload,
        `SERIALIZER.CLASS_NAME`=`ARROW_SERIALIZER`, `COMPRESSION.TYPE`=`zstd`, `COMPRESSION.LEVEL`=`4`);
        ------
    )";

    TString scriptCompactionWithoutIndexColumnDataTail = R"(
        SCHEMA:
        ALTER TABLE `/Root/test_table_hang` ADD COLUMN message Utf8;
        ------
        SCHEMA:
        ALTER OBJECT `/Root/test_table_hang` (TYPE TABLE)
        SET (ACTION=UPSERT_INDEX, NAME=index_ngramm_message, TYPE=BLOOM_NGRAMM_FILTER,
             FEATURES=`{"column_name" : "message", "ngramm_size" : 3, "hashes_count" : 2, "filter_size_bytes" : 512,
                        "records_count" : 3000, "case_sensitive" : false,
                        "data_extractor" : {"class_name" : "DEFAULT"}, "bits_storage_type": "SIMPLE_STRING"}`);
        ------
        SCHEMA:
        ALTER OBJECT `/Root/test_table_hang` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=message,
        `SERIALIZER.CLASS_NAME`=`ARROW_SERIALIZER`, `COMPRESSION.TYPE`=`zstd`, `COMPRESSION.LEVEL`=`4`);
        ------
        ONE_COMPACTION
        ------
        READ: SELECT COUNT(*) FROM `/Root/test_table_hang` WHERE message LIKE '%abc%';
        EXPECTED: [[0u]]
        ------
    )";

    Y_UNIT_TEST(CompactionWithoutIndexColumnData) {
        static constexpr ui64 MAX_ROW_CNT = 3;
        static constexpr i64 BASE_TIMESTAMP_US = 1760449859000000;   // 2025-10-14T13:50:59Z, the ticket's crash time

        const auto buildBatch = [](const ui64 offsetStart) {
            NColumnShard::TTableUpdatesBuilder updates(NArrow::MakeArrowSchema(
                { { "timestamp", NScheme::TTypeInfo(NScheme::NTypeIds::Timestamp) },
                    { "resource_type", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8) },
                    { "resource_id", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8) },
                    { "stream_name", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8) },
                    { "partition", NScheme::TTypeInfo(NScheme::NTypeIds::Uint32) },
                    { "offset", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64) },
                    { "index", NScheme::TTypeInfo(NScheme::NTypeIds::Uint32) },
                    { "level", NScheme::TTypeInfo(NScheme::NTypeIds::Int32) },
                    { "json_payload", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8) },
                    { "ingested_at", NScheme::TTypeInfo(NScheme::NTypeIds::Timestamp) },
                    { "saved_at", NScheme::TTypeInfo(NScheme::NTypeIds::Timestamp) },
                    { "request_id", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8) } },
                { "timestamp", "resource_type", "resource_id", "stream_name", "partition", "offset", "index" }));
            for (ui64 i = 0; i < MAX_ROW_CNT; ++i) {
                const ui64 offset = offsetStart + i;
                updates.AddRow()
                    .Add<i64>(BASE_TIMESTAMP_US + offset)
                    .Add("resource_type")
                    .Add("resource_id")
                    .Add("stream")
                    .Add<ui32>(0)
                    .Add<ui64>(offset)
                    .Add<ui32>(0)
                    .Add<i32>(1)
                    .Add(R"({"a" : "b"})")
                    .Add<i64>(BASE_TIMESTAMP_US)
                    .Add<i64>(BASE_TIMESTAMP_US)
                    .Add(std::string("request_") + std::to_string(offset));
            }
            return Base64Encode(NArrow::NSerialization::TNativeSerializer().SerializeFull(updates.BuildArrow()));
        };
        const TString script = TStringBuilder() << scriptCompactionWithoutIndexColumnDataHead << std::format(R"(
        BULK_UPSERT:
            /Root/test_table_hang
            {}
            EXPECT_STATUS:SUCCESS
        ------
        BULK_UPSERT:
            /Root/test_table_hang
            {}
            EXPECT_STATUS:SUCCESS
        ------
        )",
                                                                    buildBatch(0).c_str(), buildBatch(MAX_ROW_CNT).c_str())
                                                << scriptCompactionWithoutIndexColumnDataTail
                                                << std::format(R"(
        READ: SELECT COUNT(*) FROM `/Root/test_table_hang`;
        EXPECTED: [[{}u]]
        )",
                                                       2 * MAX_ROW_CNT);
        Variator::ToExecutor(Variator::SingleScript(script))
            .Execute(TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true));
    }

    TString scriptDifferentIndexesConfig = R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_ngramm_resource_id, TYPE=BLOOM_NGRAMM_FILTER,
        FEATURES=`{"column_name" : "resource_id", "ngramm_size" : $$3|8$$, "false_positive_probability" : $$0.01|0.05|0.1$$,
                   "case_sensitive": $$false|true$$,
                   "data_extractor" : {"class_name" : "DEFAULT"}, "bits_storage_type": "$$SIMPLE_STRING|BITSET$$"}`);
    )";

    Y_UNIT_TEST_STRING_VARIATOR(DifferentIndexesConfigDefaultLike, scriptDifferentIndexesConfig) {
        TTestIndexesScenario().SetStorageId("__DEFAULT").Initialize().ExecuteDifferentConfigurationScenarios(__SCRIPT_CONTENT, "LIKE");
    }
    Y_UNIT_TEST_STRING_VARIATOR(DifferentIndexesConfigLocalLike, scriptDifferentIndexesConfig) {
        TTestIndexesScenario().SetStorageId("__LOCAL_METADATA").Initialize().ExecuteDifferentConfigurationScenarios(__SCRIPT_CONTENT, "LIKE");
    }

    TString scriptDifferentIndexesConfigIlike = R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_ngramm_resource_id, TYPE=BLOOM_NGRAMM_FILTER,
        FEATURES=`{"column_name" : "resource_id", "ngramm_size" : $$3|8$$, "false_positive_probability" : $$0.01|0.05|0.1$$,
                   "case_sensitive": $$false$$,
                   "data_extractor" : {"class_name" : "DEFAULT"}, "bits_storage_type": "$$SIMPLE_STRING|BITSET$$"}`);
    )";

    Y_UNIT_TEST_STRING_VARIATOR(DifferentIndexesConfigDefaultIlike, scriptDifferentIndexesConfigIlike) {
        TTestIndexesScenario().SetStorageId("__DEFAULT").Initialize().ExecuteDifferentConfigurationScenarios(__SCRIPT_CONTENT, "ILIKE");
    }
    Y_UNIT_TEST_STRING_VARIATOR(DifferentIndexesConfigLocalIlike, scriptDifferentIndexesConfigIlike) {
        TTestIndexesScenario().SetStorageId("__LOCAL_METADATA").Initialize().ExecuteDifferentConfigurationScenarios(__SCRIPT_CONTENT, "ILIKE");
    }

    Y_UNIT_TEST(CheckThatIndexIsUsedInQueries, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings()
            .SetColumnShardAlterObjectEnabled(true)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        csController->SetOverrideMemoryLimitForPortionReading(1e+10);
        csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());

        auto helper = TLocalHelper(kikimr);
        helper.CreateTestOlapTable();
        helper.SetForcedCompaction();

        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1000000, 300000000, 10000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1100000, 300100000, 10000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1200000, 300200000, 10000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1300000, 300300000, 10000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1400000, 300400000, 10000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 2000000, 200000000, 70000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 3000000, 100000000, 110000);
        csController->WaitCompactions(TDuration::Seconds(5));

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_resource_id, TYPE=BLOOM_FILTER,
                FEATURES=`{"column_name" : "resource_id", "false_positive_probability" : 0.01}`);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_OPTIONS, SCHEME_NEED_ACTUALIZATION=`true`);
        )");

        csController->WaitActualization(TDuration::Seconds(10));

        const ui64 skipBefore = csController->GetIndexesSkippingOnSelect().Val();

        auto it = kikimr.GetTableClient().StreamExecuteScanQuery(R"(
            --!syntax_v1
            SELECT COUNT(*)
            FROM `/Root/olapStore/olapTable`
            WHERE resource_id = 'nonexistent_value'
        )").GetValueSync();

        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        CompareYson(StreamResultToYson(it), R"([[0u;]])");

        const ui64 skipAfter = csController->GetIndexesSkippingOnSelect().Val();
        UNIT_ASSERT_C(skipAfter > skipBefore, "Expected bloom index to skip at least one portion");
    }

    Y_UNIT_TEST(CheckThatIndexIsNotUsedInQueries, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings()
            .SetColumnShardAlterObjectEnabled(true)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        csController->SetOverrideMemoryLimitForPortionReading(1e+10);
        csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());

        auto helper = TLocalHelper(kikimr);
        helper.CreateTestOlapTable();
        helper.SetForcedCompaction();

        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1000000, 300000000, 10000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1100000, 300100000, 10000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1200000, 300200000, 10000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1300000, 300300000, 10000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1400000, 300400000, 10000);
        csController->WaitCompactions(TDuration::Seconds(5));

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_resource_id, TYPE=BLOOM_FILTER,
                FEATURES=`{"column_name" : "resource_id", "false_positive_probability" : 0.01}`);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_OPTIONS, SCHEME_NEED_ACTUALIZATION=`true`);
        )");

        csController->WaitActualization(TDuration::Seconds(20));

        const ui64 skipBefore = csController->GetIndexesSkippingOnSelect().Val();
        const ui64 approveBefore = csController->GetIndexesApprovedOnSelect().Val();

        auto it = kikimr.GetTableClient().StreamExecuteScanQuery(R"(
            --!syntax_v1
            SELECT COUNT(*)
            FROM `/Root/olapStore/olapTable`
            WHERE level = -1
        )").GetValueSync();

        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        CompareYson(StreamResultToYson(it), R"([[0u;]])");

        const ui64 skipAfter = csController->GetIndexesSkippingOnSelect().Val();
        const ui64 approveAfter = csController->GetIndexesApprovedOnSelect().Val();

        UNIT_ASSERT_VALUES_EQUAL_C(approveAfter, approveBefore, TStringBuilder() << "Bloom index must not be approved for predicate on non-indexed column. before=" << approveBefore << ", after=" << approveAfter);
        UNIT_ASSERT_VALUES_EQUAL_C(skipAfter, skipBefore, TStringBuilder() << "Bloom index must not be checked for predicate on non-indexed column. before=" << skipBefore << ", after=" << skipAfter);
    }

    Y_UNIT_TEST(TestCompatibilityWithOtherIndices, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings()
            .SetColumnShardAlterObjectEnabled(true)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        csController->SetOverrideMemoryLimitForPortionReading(1e+10);
        csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());
        auto& client = kikimr.GetTestClient();

        auto helper = TLocalHelper(kikimr);
        helper.CreateTestOlapTable();
        helper.SetForcedCompaction();

        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1000000, 300000000, 10000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1100000, 300100000, 10000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1200000, 300200000, 10000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1300000, 300300000, 10000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1400000, 300400000, 10000);
        csController->WaitCompactions(TDuration::Seconds(5));

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_resource_id_bf, TYPE=BLOOM_FILTER,
                FEATURES=`{"column_name" : "resource_id", "false_positive_probability" : 0.01}`);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_uid_bf, TYPE=BLOOM_FILTER,
                FEATURES=`{"column_name" : "uid", "false_positive_probability" : 0.01}`);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_resource_id_ngram, TYPE=BLOOM_NGRAMM_FILTER,
                FEATURES=`{"column_name" : "resource_id", "ngramm_size" : 3, "false_positive_probability" : 0.01, "case_sensitive" : false}`);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_OPTIONS, SCHEME_NEED_ACTUALIZATION=`true`);
        )");

        csController->WaitActualization(TDuration::Seconds(20));

        WriteTestData(kikimr, "/Root/olapStore/olapTable", 2100000, 500000000, 10000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 2200000, 500100000, 10000);
        csController->WaitCompactions(TDuration::Seconds(5));

        const ui64 skipBefore = csController->GetIndexesSkippingOnSelect().Val();

        auto it = kikimr.GetTableClient().StreamExecuteScanQuery(R"(
            --!syntax_v1
            SELECT COUNT(*)
            FROM `/Root/olapStore/olapTable`
            WHERE resource_id = 'nonexistent_value' AND uid = 'missing_uid'
        )").GetValueSync();

        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        CompareYson(StreamResultToYson(it), R"([[0u;]])");
        const ui64 skipAfter = csController->GetIndexesSkippingOnSelect().Val();
        UNIT_ASSERT_C(skipAfter > skipBefore, "Expected at least one skipped portion after indexes activation");

        auto tableDesc = client.Ls("/Root/olapStore/olapTable");
        auto indexes = tableDesc->Record.GetPathDescription().GetColumnTableDescription().GetSchema().GetIndexes();
        std::unordered_set<TString> expectedIndexNames{"index_resource_id_bf", "index_uid_bf", "index_resource_id_ngram"};
        UNIT_ASSERT_VALUES_EQUAL_C(indexes.size(), expectedIndexNames.size(), "Unexpected number of indexes on /Root/olapStore/olapTable");
        for (auto&& index : indexes) {
            UNIT_ASSERT_C(expectedIndexNames.erase(index.GetName()), TStringBuilder() << "Unexpected index in schema: " << index.GetName());
        }

        UNIT_ASSERT_C(expectedIndexNames.empty(), "Some expected indexes were not found in schema");
    }

    Y_UNIT_TEST(VerifyBloomFilterIndexSpeedsUpQueriesInAppropriateScenarios, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings()
            .SetColumnShardAlterObjectEnabled(true)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        csController->SetOverrideMemoryLimitForPortionReading(1e+10);
        csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());

        auto helper = TLocalHelper(kikimr);
        helper.CreateTestOlapTable();
        helper.SetForcedCompaction();

        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1000000, 300000000, 10000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1100000, 300100000, 10000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1200000, 300200000, 10000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1300000, 300300000, 10000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 1400000, 300400000, 10000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 2000000, 200000000, 70000);
        WriteTestData(kikimr, "/Root/olapStore/olapTable", 3000000, 100000000, 110000);
        csController->WaitCompactions(TDuration::Seconds(5));

        const auto executeProbeQuery = [&]() {
            auto it = kikimr.GetTableClient().StreamExecuteScanQuery(R"(
                --!syntax_v1
                SELECT COUNT(*)
                FROM `/Root/olapStore/olapTable`
                WHERE resource_id = '0'
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            CompareYson(StreamResultToYson(it), "[[0u;]]");
        };

        const ui64 skipBeforeNoIndex = csController->GetIndexesSkippingOnSelect().Val();
        const ui64 approveBeforeNoIndex = csController->GetIndexesApprovedOnSelect().Val();
        executeProbeQuery();
        const ui64 skipAfterNoIndex = csController->GetIndexesSkippingOnSelect().Val();
        const ui64 approveAfterNoIndex = csController->GetIndexesApprovedOnSelect().Val();
        UNIT_ASSERT_VALUES_EQUAL_C(skipAfterNoIndex, skipBeforeNoIndex, "No index configured yet, skipping counter must not change");
        UNIT_ASSERT_VALUES_EQUAL_C(approveAfterNoIndex, approveBeforeNoIndex, "No index configured yet, approve counter must not change");

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_resource_id_bf_probe, TYPE=BLOOM_FILTER,
                FEATURES=`{"column_name" : "resource_id", "false_positive_probability" : 0.001}`);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_OPTIONS, SCHEME_NEED_ACTUALIZATION=`true`);
        )");

        csController->WaitActualization(TDuration::Seconds(10));
        csController->WaitCompactions(TDuration::Seconds(5));

        const ui64 skipBeforeWithIndex = csController->GetIndexesSkippingOnSelect().Val();
        const ui64 approveBeforeWithIndex = csController->GetIndexesApprovedOnSelect().Val();
        const ui64 skippedNoDataBeforeWithIndex = csController->GetIndexesSkippedNoData().Val();
        executeProbeQuery();
        const ui64 skippedPortions = csController->GetIndexesSkippingOnSelect().Val() - skipBeforeWithIndex;
        const ui64 approvedPortions = csController->GetIndexesApprovedOnSelect().Val() - approveBeforeWithIndex;

        UNIT_ASSERT_VALUES_EQUAL_C(csController->GetIndexesSkippedNoData().Val(), skippedNoDataBeforeWithIndex, "Every portion must have bloom data; otherwise select falls back to reading data");
        UNIT_ASSERT_VALUES_EQUAL_C(approvedPortions, 0, "Absent resource_id must not produce bloom false positives on any portion");
        UNIT_ASSERT_C(skippedPortions >= 3, TStringBuilder() << "Bloom filter must skip multiple portions for resource_id = '0', skipped=" << skippedPortions);
    }

    Y_UNIT_TEST(TestIndicesWorkOnSupportedDataTypes) {
        const bool UseQueryService = true;
        auto settings = TKikimrSettings()
            .SetColumnShardAlterObjectEnabled(true)
            .SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableColumnShardConfig()->SetDisabledOnSchemeShard(false);
        TKikimrRunner kikimr(settings);
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        csController->SetOverrideMemoryLimitForPortionReading(1e+10);
        csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());
        auto& client = kikimr.GetTestClient();

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/indexTypesTable`
            (
                id Int32 NOT NULL,
                uid Utf8,
                resource_id Utf8,
                message Utf8,
                PRIMARY KEY (id)
            )
            PARTITION BY HASH(id)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1)
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/indexTypesTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_uid_bf, TYPE=BLOOM_FILTER,
                FEATURES=`{"column_name" : "uid", "false_positive_probability" : 0.01}`);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/indexTypesTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_resource_bf, TYPE=BLOOM_FILTER,
                FEATURES=`{"column_name" : "resource_id", "false_positive_probability" : 0.01}`);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/indexTypesTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_message_ngram, TYPE=BLOOM_NGRAMM_FILTER,
                FEATURES=`{"column_name" : "message", "ngramm_size" : 3, "false_positive_probability" : 0.01, "case_sensitive" : false}`);
        )");

        if (UseQueryService) {
            auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            auto result = session.ExecuteQuery(R"(
                --!syntax_v1
                UPSERT INTO `/Root/indexTypesTable` (id, uid, resource_id, message) VALUES
                    (1, "uid_1", "res_a", "alpha"),
                    (2, "uid_2", "res_b", "beta"),
                    (3, "uid_3", "res_c", "gamma"),
                    (4, "uid_4", "res_b", "delta");
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        } else {
            auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
            auto result = session.ExecuteDataQuery(R"(
                --!syntax_v1
                UPSERT INTO `/Root/indexTypesTable` (id, uid, resource_id, message) VALUES
                    (1, "uid_1", "res_a", "alpha"),
                    (2, "uid_2", "res_b", "beta"),
                    (3, "uid_3", "res_c", "gamma"),
                    (4, "uid_4", "res_b", "delta");
            )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        CompactColumnTable(kikimr, "/Root/indexTypesTable");
        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/indexTypesTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, SCHEME_NEED_ACTUALIZATION=`true`);
        )");
        csController->WaitActualization(TDuration::Seconds(10));

        auto checkCount = [&](const TString& query, TStringBuf expectedYson) {
            auto it = kikimr.GetTableClient().StreamExecuteScanQuery(query).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            CompareYson(TString(expectedYson), StreamResultToYson(it));
        };

        checkCount(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/indexTypesTable` WHERE uid = "uid_2"
        )", "[[1u;]]");

        checkCount(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/indexTypesTable` WHERE resource_id = "res_b"
        )", "[[2u;]]");

        checkCount(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/indexTypesTable` WHERE message LIKE "%ta%"
        )", "[[2u;]]");

        auto tableDesc = client.Ls("/Root/indexTypesTable");
        auto indexes = tableDesc->Record.GetPathDescription().GetColumnTableDescription().GetSchema().GetIndexes();
        std::unordered_set<TString> expectedIndexNames{"idx_uid_bf", "idx_resource_bf", "idx_message_ngram"};
        UNIT_ASSERT_VALUES_EQUAL(indexes.size(), expectedIndexNames.size());
        for (auto&& index : indexes) {
            UNIT_ASSERT(expectedIndexNames.erase(index.GetName()));
        }

        UNIT_ASSERT(expectedIndexNames.empty());
    }

    Y_UNIT_TEST(BloomFilterEqualOnDifferentTypesAndNulls) {
        const bool UseQueryService = true;
        auto settings = TKikimrSettings().SetColumnShardAlterObjectEnabled(true).SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableColumnShardConfig()->SetDisabledOnSchemeShard(false);
        TKikimrRunner kikimr(settings);
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        csController->SetOverrideMemoryLimitForPortionReading(1e+10);
        csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/bloomEqualTypesTable`
            (
                id Int32 NOT NULL,
                str_col Utf8,
                int_col Int32,
                bool_col Bool,
                ts_col Timestamp,
                message Utf8,
                PRIMARY KEY (id)
            )
            PARTITION BY HASH(id)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1)
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/bloomEqualTypesTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_str_bf, TYPE=BLOOM_FILTER,
                FEATURES=`{"column_name" : "str_col", "false_positive_probability" : 0.01}`);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/bloomEqualTypesTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_int_bf, TYPE=BLOOM_FILTER,
                FEATURES=`{"column_name" : "int_col", "false_positive_probability" : 0.01}`);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/bloomEqualTypesTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_bool_bf, TYPE=BLOOM_FILTER,
                FEATURES=`{"column_name" : "bool_col", "false_positive_probability" : 0.01}`);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/bloomEqualTypesTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_ts_bf, TYPE=BLOOM_FILTER,
                FEATURES=`{"column_name" : "ts_col", "false_positive_probability" : 0.01}`);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/bloomEqualTypesTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_message_ngram, TYPE=BLOOM_NGRAMM_FILTER,
                FEATURES=`{"column_name" : "message", "ngramm_size" : 3, "false_positive_probability" : 0.01, "case_sensitive" : false}`);
        )");

        {
            auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            auto result = session.ExecuteQuery(R"(
                --!syntax_v1
                UPSERT INTO `/Root/bloomEqualTypesTable`
                    (id, str_col, int_col, bool_col, ts_col, message)
                VALUES
                    (1, "alpha", 10, true, Timestamp("2024-01-01T00:00:00Z"), "alpha"),
                    (2, NULL, 20, false, NULL, "BETA"),
                    (3, "beta", NULL, NULL, Timestamp("2024-01-02T00:00:00Z"), "beta"),
                    (4, "alpha", 30, true, Timestamp("2024-01-03T00:00:00Z"), "delta");
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        CompactColumnTable(kikimr, "/Root/bloomEqualTypesTable");
        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/bloomEqualTypesTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, SCHEME_NEED_ACTUALIZATION=`true`);
        )");

        csController->WaitActualization(TDuration::Seconds(10));

        auto checkCount = [&](const TString& query, TStringBuf expectedYson) {
            auto it = kikimr.GetTableClient().StreamExecuteScanQuery(query).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            CompareYson(TString(expectedYson), StreamResultToYson(it));
        };

        auto checkSkipOnAbsentEqual = [&](const TString& query, TStringBuf columnName) {
            const intptr_t skipBefore = csController->GetIndexesSkippingOnSelect().Val();
            const intptr_t approveBefore = csController->GetIndexesApprovedOnSelect().Val();
            checkCount(query, "[[0u;]]");
            UNIT_ASSERT_C(
                csController->GetIndexesSkippingOnSelect().Val() > skipBefore,
                TStringBuilder() << "Expected bloom index to skip at least one portion for absent value on " << columnName);
            UNIT_ASSERT_VALUES_EQUAL_C(
                csController->GetIndexesApprovedOnSelect().Val(),
                approveBefore,
                TStringBuilder() << "Bloom index must not approve portions for absent value on " << columnName);
        };

        checkCount(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/bloomEqualTypesTable` WHERE str_col = "alpha"
        )", "[[2u;]]");

        checkCount(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/bloomEqualTypesTable` WHERE int_col = 20
        )", "[[1u;]]");

        checkCount(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/bloomEqualTypesTable` WHERE bool_col = true
        )", "[[2u;]]");

        checkCount(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/bloomEqualTypesTable` WHERE bool_col = false
        )", "[[1u;]]");

        checkCount(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/bloomEqualTypesTable`
            WHERE ts_col = Timestamp("2024-01-02T00:00:00Z")
        )", "[[1u;]]");

        checkCount(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/bloomEqualTypesTable` WHERE message = "beta"
        )", "[[1u;]]");

        checkCount(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/bloomEqualTypesTable` WHERE message = "BETA"
        )", "[[1u;]]");

        checkSkipOnAbsentEqual(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/bloomEqualTypesTable` WHERE str_col = "missing"
        )", "str_col");

        checkSkipOnAbsentEqual(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/bloomEqualTypesTable` WHERE int_col = 99999
        )", "int_col");

        checkSkipOnAbsentEqual(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/bloomEqualTypesTable` WHERE ts_col = Timestamp("2024-01-04T00:00:00Z")
        )", "ts_col");

        checkSkipOnAbsentEqual(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/bloomEqualTypesTable` WHERE message = "missing"
        )", "message");

        checkCount(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/bloomEqualTypesTable` WHERE str_col IS NULL
        )", "[[1u;]]");

        checkCount(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/bloomEqualTypesTable` WHERE int_col IS NULL
        )", "[[1u;]]");

        checkCount(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/bloomEqualTypesTable` WHERE bool_col IS NULL
        )", "[[1u;]]");

        checkCount(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/bloomEqualTypesTable` WHERE ts_col IS NULL
        )", "[[1u;]]");

        const intptr_t approveBeforeNullOnly = csController->GetIndexesApprovedOnSelect().Val();

        {
            auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            auto result = session.ExecuteQuery(R"(
                --!syntax_v1
                UPSERT INTO `/Root/bloomEqualTypesTable` (id, str_col)
                SELECT CAST(item AS Int32) AS id, CAST(NULL AS Utf8?) AS str_col
                FROM AS_TABLE(ListMap(ListFromRange(100, 110), ($x) -> { RETURN AsStruct($x AS item); }));
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        CompactColumnTable(kikimr, "/Root/bloomEqualTypesTable");
        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/bloomEqualTypesTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, SCHEME_NEED_ACTUALIZATION=`true`);
        )");

        csController->WaitActualization(TDuration::Seconds(10));

        checkCount(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/bloomEqualTypesTable` WHERE str_col = "missing_in_null_portion"
        )", "[[0u;]]");

        UNIT_ASSERT_VALUES_EQUAL(csController->GetIndexesApprovedOnSelect().Val(), approveBeforeNullOnly);

        checkCount(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/bloomEqualTypesTable` WHERE str_col IS NULL
        )", "[[11u;]]");
    }

    Y_UNIT_TEST(BloomFilterEqualWithMismatchedNumericTypes) {
        const bool UseQueryService = true;
        auto settings = TKikimrSettings().SetColumnShardAlterObjectEnabled(true).SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableColumnShardConfig()->SetDisabledOnSchemeShard(false);
        TKikimrRunner kikimr(settings);
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/bloomInt32PredicateTable` (
                id Int32 NOT NULL,
                v Int64,
                PRIMARY KEY (id),
                INDEX idx_v_bf LOCAL USING bloom_filter ON (v) WITH (false_positive_probability = 0.01)
            ) PARTITION BY HASH(id) WITH (STORE = COLUMN, PARTITION_COUNT = 1)
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            UPSERT INTO `/Root/bloomInt32PredicateTable` (id, v) VALUES (1, 5l);
        )");

        CompactColumnTable(kikimr, "/Root/bloomInt32PredicateTable");
        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/bloomInt32PredicateTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, SCHEME_NEED_ACTUALIZATION=`true`);
        )");
        csController->WaitActualization(TDuration::Seconds(10));

        const TString query = R"(
            --!syntax_v1
            DECLARE $value AS Int32;
            SELECT COUNT(*) FROM `/Root/bloomInt32PredicateTable` WHERE v = $value
        )";
        const auto countWithInt32Predicate = [&](const i32 value) {
            auto params = kikimr.GetTableClient().GetParamsBuilder().AddParam("$value").Int32(value).Build().Build();
            auto it = kikimr.GetTableClient().StreamExecuteScanQuery(query, params).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            return StreamResultToYson(it);
        };

        const intptr_t approvedBefore = csController->GetIndexesApprovedOnSelect().Val();
        CompareYson("[[1u;]]", countWithInt32Predicate(5));
        UNIT_ASSERT_C(csController->GetIndexesApprovedOnSelect().Val() > approvedBefore,
            "Expected bloom index to retain the portion for an existing Int32 parameter");

        const intptr_t skippedBefore = csController->GetIndexesSkippingOnSelect().Val();
        CompareYson("[[0u;]]", countWithInt32Predicate(6));
        UNIT_ASSERT_C(csController->GetIndexesSkippingOnSelect().Val() > skippedBefore,
            "Expected bloom index to skip the absent Int32 parameter");
    }

    Y_UNIT_TEST(MixedDateMinMaxLiteralKeepsMatchingRow) {
        AssertMixedDateIndexKeepsMatchingRow(
            R"(SELECT COUNT(*) FROM `/Root/mixedDateIndexes` WHERE ts_mm < Date("2025-01-01");)", NYdb::TParamsBuilder().Build());
    }

    Y_UNIT_TEST(MixedDateMinMaxParameterKeepsMatchingRow) {
        AssertMixedDateIndexKeepsMatchingRow(R"(
            DECLARE $from AS Timestamp;
            SELECT COUNT(*) FROM `/Root/mixedDateIndexes` WHERE dt_mm >= $from;
        )", NYdb::TParamsBuilder().AddParam("$from").Timestamp(TInstant::ParseIso8601("2024-01-01T00:00:00Z")).Build().Build());
    }

    Y_UNIT_TEST(MixedDateBloomKeepsMatchingRow) {
        AssertMixedDateIndexKeepsMatchingRow(R"(SELECT COUNT(*) FROM `/Root/mixedDateIndexes` WHERE ts64_bloom = Datetime64("2024-06-01T00:00:00Z");)",
            NYdb::TParamsBuilder().Build());
    }

    Y_UNIT_TEST(SameTimestamp64TypeUsesMinMaxIndex) {
        AssertDateMinMaxIndexSkipsPortion(
            R"(SELECT COUNT(*) FROM `/Root/mixedDateIndexes` WHERE ts64_mm < Timestamp64("2024-01-01T00:00:00Z");)",
            "same-type Timestamp64 check did not skip a portion");
    }

    Y_UNIT_TEST(TestIndicesNotWorkingOnNotSupportedDataTypes) {
        const bool UseQueryService = true;
        auto settings = TKikimrSettings()
            .SetColumnShardAlterObjectEnabled(true)
            .SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);
        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/indexUnsupportedTypesTable`
            (
                id Int32 NOT NULL,
                level Int32,
                PRIMARY KEY (id)
            )
            PARTITION BY HASH(id)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1)
        )");

        ExecQueryExpectErrorContains(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/indexUnsupportedTypesTable` (TYPE TABLE) SET (
                ACTION=UPSERT_INDEX,
                NAME=idx_level_ngram,
                TYPE=BLOOM_NGRAMM_FILTER,
                FEATURES=`{"column_name" : "level", "ngramm_size" : 3, "false_positive_probability" : 0.01}`
            );
        )", "column type");

    }

    Y_UNIT_TEST(IndexesModificationError, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);

        TLocalHelper(kikimr).CreateTestOlapTable();

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();

        ExecQuery(kikimr, UseQueryService,
            TStringBuilder() << R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_uid, TYPE=BLOOM_FILTER,
                    FEATURES=`{"column_name" : "uid", "false_positive_probability" : 0.05}`);
                )");

        {
            auto alterQuery = TStringBuilder() <<
                              R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_uid, TYPE=BLOOM_FILTER,
                    FEATURES=`{"column_name" : "resource_id", "false_positive_probability" : 0}`);
                )";
            if (UseQueryService) {
                auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
                auto result = session.ExecuteQuery(alterQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
                UNIT_ASSERT_VALUES_UNEQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);
            } else {
                auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
                auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
                UNIT_ASSERT_VALUES_UNEQUAL(alterResult.GetStatus(), NYdb::EStatus::SUCCESS);
            }
        }

        {
            auto alterQuery = TStringBuilder() <<
                              R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_uid, TYPE=BLOOM_FILTER,
                    FEATURES=`{"column_name" : "uid", "false_positive_probability" : 0}`);
                )";
            if (UseQueryService) {
                auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
                auto result = session.ExecuteQuery(alterQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
                UNIT_ASSERT_VALUES_UNEQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);
            } else {
                auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
                auto alterResult = session.ExecuteSchemeQuery(alterQuery).GetValueSync();
                UNIT_ASSERT_VALUES_UNEQUAL(alterResult.GetStatus(), NYdb::EStatus::SUCCESS);
            }
        }

        ExecQuery(kikimr, UseQueryService,
            TStringBuilder() << R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_INDEX, NAME=index_uid, TYPE=BLOOM_FILTER,
                    FEATURES=`{"column_name" : "uid", "false_positive_probability" : 0.01, "bits_storage_type": "BITSET"}`);
                )");
        ExecQuery(kikimr, UseQueryService,
            TStringBuilder() << "ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=DROP_INDEX, NAME=index_uid);");
    }

    Y_UNIT_TEST(BloomNgramFilterSizeBasedOnUniqueNgrams) {
        class TIndexSizeCapturingController : public NOlap::TWaitCompactionController {
        private:
            using TBase = NOlap::TWaitCompactionController;
            mutable TMutex SizeMutex;
            std::vector<ui32> CompactionIndexBlobSizes;

            bool DoOnWriteIndexComplete(
                const NOlap::TColumnEngineChanges& change, const ::NKikimr::NColumnShard::TColumnShard& shard) override
            {
                if (change.TypeString() == NOlap::TCompactColumnEngineChanges::StaticTypeName()) {
                    if (auto* compaction = dynamic_cast<const NOlap::TChangesWithAppend*>(&change)) {
                        TGuard<TMutex> g(SizeMutex);
                        for (auto&& portion : compaction->GetAppendedPortions()) {
                            for (auto&& idx : portion.GetPortionResult().GetIndexesVerified()) {
                                CompactionIndexBlobSizes.push_back(idx.GetRawBytes());
                            }
                        }
                    }
                }
                return TBase::DoOnWriteIndexComplete(change, shard);
            }

        public:
            std::vector<ui32> GetCompactionIndexBlobSizes() const {
                TGuard<TMutex> g(SizeMutex);
                return CompactionIndexBlobSizes;
            }
        };

        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableColumnShardConfig()->SetReaderClassName("SIMPLE");
        TKikimrRunner kikimr(settings);

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<TIndexSizeCapturingController>();
        csController->SetOverrideMemoryLimitForPortionReading(1e+10);
        csController->SetOverrideBlobSplitSettings(NOlap::NSplitter::TSplitSettings());
        csController->SetCompactionControl(NYDBTest::EOptimizerCompactionWeightControl::Disable);
        TLocalHelper(kikimr).CreateTestOlapStandaloneTable();

        {
            auto tableClient = kikimr.GetTableClient();
            auto session = tableClient.CreateSession().GetValueSync().GetSession();
            auto alterResult = session.ExecuteSchemeQuery(R"(
                ALTER OBJECT `/Root/olapTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=index_ngramm_resource_id, TYPE=BLOOM_NGRAMM_FILTER,
                    FEATURES=`{"column_name" : "resource_id", "ngramm_size" : 3, "false_positive_probability" : 0.01,
                               "data_extractor" : {"class_name" : "DEFAULT"}, "bits_storage_type": "SIMPLE_STRING"}`);
            )").GetValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }

        {
            auto tableClient = kikimr.GetTableClient();
            auto session = tableClient.CreateSession().GetValueSync().GetSession();
            auto alterResult = session.ExecuteSchemeQuery(R"(
                ALTER OBJECT `/Root/olapTable` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS,
                    `COMPACTION_PLANNER.CLASS_NAME`=`lc-buckets`,
                    `COMPACTION_PLANNER.FEATURES`=`
                    {"levels" : [{"class_name" : "Zero", "portions_live_duration" : "10s",
                                  "expected_blobs_size" : 2048000, "portions_count_available" : 1},
                                 {"class_name" : "Zero"}]}`);
            )").GetValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), NYdb::EStatus::SUCCESS, alterResult.GetIssues().ToString());
        }

        constexpr ui32 UniqueResourceIds = 100;
        for (ui32 batch = 0; batch < 10; ++batch) {
            WriteTestData(kikimr, "/Root/olapTable", 1000000, 300000000 + batch * UniqueResourceIds, UniqueResourceIds);
        }

        csController->SetCompactionControl(NYDBTest::EOptimizerCompactionWeightControl::Force);
        UNIT_ASSERT(csController->WaitCompactions(TDuration::Seconds(15)));

        constexpr ui64 MaxFilterSizeBytes = NLocalIndex::NBloom::TConstants::MaxFilterSizeBytes;

        auto sizes = csController->GetCompactionIndexBlobSizes();
        UNIT_ASSERT_C(!sizes.empty(), "Compaction should produce at least one index blob");

        for (auto&& blobSize : sizes) {
            UNIT_ASSERT_C(blobSize > 0, "Index blob size must be positive");
            UNIT_ASSERT_C((blobSize & (blobSize - 1)) == 0, "Index blob size must be a power of 2, got: " << blobSize);
            UNIT_ASSERT_C(blobSize < MaxFilterSizeBytes / 4, "With only " << UniqueResourceIds << " unique resource_ids the filter should be much smaller than max (" << MaxFilterSizeBytes << "), got: " << blobSize);
        }

        auto tableClient = kikimr.GetTableClient();
        {
            auto it = tableClient.StreamExecuteScanQuery(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
                SELECT COUNT(*) FROM `/Root/olapTable`
                WHERE resource_id = '1000050'
            )").GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            CompareYson(result, "[[10u;]]");
        }

        {
            auto it = tableClient.StreamExecuteScanQuery(R"(
                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";
                SELECT COUNT(*) FROM `/Root/olapTable`
                WHERE resource_id = 'nonexistent_value'
            )").GetValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), NYdb::EStatus::SUCCESS, it.GetIssues().ToString());
            TString result = StreamResultToYson(it);
            CompareYson(result, "[[0u;]]");
        }

        UNIT_ASSERT_C(csController->GetIndexesSkippingOnSelect().Val() > 0,
            "Bloom ngram filter should skip at least some portions for a nonexistent value");
    }

    Y_UNIT_TEST(BloomNgramAlterObjectNgramAndFilterBytesThenSqlAlterFpp, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        TKikimrRunner kikimr(settings);
        auto& client = kikimr.GetTestClient();

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapAlterObjectNgramFilterThenSqlFpp`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        ExecQuery(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/olapAlterObjectNgramFilterThenSqlFpp` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_ngram, TYPE=BLOOM_NGRAMM_FILTER,
                FEATURES=`{"column_name" : "resource_id", "ngramm_size" : 5, "filter_size_bytes" : 2048, "records_count" : 10000, "case_sensitive" : true}`);
        )");

        auto readNgram = [&]() {
            auto desc = client.Ls("/Root/olapAlterObjectNgramFilterThenSqlFpp");
            UNIT_ASSERT_C(desc->Record.GetPathDescription().HasColumnTableDescription(), "expected column table path");
            const auto& schema = desc->Record.GetPathDescription().GetColumnTableDescription().GetSchema();
            for (auto&& idx : schema.GetIndexes()) {
                if (idx.GetName() == "idx_ngram" && idx.HasBloomNGrammFilter()) {
                    const auto& f = idx.GetBloomNGrammFilter();
                    return std::make_tuple(
                        f.GetNGrammSize(),
                        f.GetCaseSensitive(),
                        f.GetFilterSizeBytes());
                }
            }

            UNIT_ASSERT_C(false, "idx_ngram with BloomNGrammFilter not found");
            return std::make_tuple(0u, false, 0u);
        };

        {
            const auto [ngram, cs, filterBytes] = readNgram();
            UNIT_ASSERT_VALUES_EQUAL_C(ngram, 5u, "ngramm_size from ALTER OBJECT FEATURES");
            UNIT_ASSERT_C(filterBytes > 0 && filterBytes <= 2048u,
                TStringBuilder() << "filter_size_bytes after UPSERT (normalized from FEATURES), got " << filterBytes);
            UNIT_ASSERT_VALUES_EQUAL_C(cs, true, "case_sensitive after UPSERT");
        }

        ExecQueryExpectErrorContains(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapAlterObjectNgramFilterThenSqlFpp` ALTER INDEX idx_ngram SET (false_positive_probability = 0.07);
        )", "cannot change false_positive_probability on a bloom ngram index created with deprecated sizing");

        {
            const auto [ngram, cs, filterBytes] = readNgram();
            UNIT_ASSERT_VALUES_EQUAL_C(ngram, 5u, "ngram_size unchanged after rejected ALTER");
            UNIT_ASSERT_VALUES_EQUAL_C(cs, true, "case_sensitive unchanged after rejected ALTER");
            UNIT_ASSERT_C(filterBytes > 0 && filterBytes <= 2048u,
                TStringBuilder() << "filter_size_bytes unchanged after rejected ALTER, got " << filterBytes);
        }
    }

    Y_UNIT_TEST(BloomNgramFppIndexRejectsDeprecatedSizingUpsert, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        TKikimrRunner kikimr(settings);

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapFppThenOldSizing`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapFppThenOldSizing`
            ADD INDEX idx_ngram LOCAL USING bloom_ngram_filter
                ON (resource_id)
                WITH (ngram_size = 3, false_positive_probability = 0.05, case_sensitive = true);
        )");

        ExecQueryExpectErrorContains(kikimr, UseQueryService, R"(
            ALTER OBJECT `/Root/olapFppThenOldSizing` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=idx_ngram, TYPE=BLOOM_NGRAMM_FILTER,
                FEATURES=`{"column_name" : "resource_id", "ngramm_size" : 3, "filter_size_bytes" : 1024, "records_count" : 5000}`);
        )", "cannot switch bloom ngram index from false_positive_probability mode to deprecated sizing");
    }

    Y_UNIT_TEST(BloomNgramAlterIndexBasic, EUseQueryService, ELocalIndexAsSchemeObject) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        const bool LocalIndexAsSchemeObject = (Arg<1>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(LocalIndexAsSchemeObject);
        TKikimrRunner kikimr(settings);

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapAlterIdx`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapAlterIdx`
            ADD INDEX idx_ngram LOCAL USING bloom_ngram_filter
                ON (resource_id)
                WITH (ngram_size = 3, false_positive_probability = 0.01, case_sensitive = true);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapAlterIdx` ALTER INDEX idx_ngram SET (false_positive_probability = 0.05);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapAlterIdx` ALTER INDEX idx_ngram SET (ngram_size = 4);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapAlterIdx` ALTER INDEX idx_ngram SET (case_sensitive = false);
        )");
    }

    Y_UNIT_TEST(BloomNgramAlterIndexKeepsSameSchemeIndexId, EUseQueryService, ELocalIndexAsSchemeObject) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        const bool LocalIndexAsSchemeObject = (Arg<1>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(LocalIndexAsSchemeObject);
        TKikimrRunner kikimr(settings);
        auto& client = kikimr.GetTestClient();

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapAlterIdxSameSchemeId`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapAlterIdxSameSchemeId`
            ADD INDEX idx_ngram LOCAL USING bloom_ngram_filter
                ON (resource_id)
                WITH (ngram_size = 3, false_positive_probability = 0.02, case_sensitive = true);
        )");

        auto readBloomNgramIndexIdAndFpp = [&]() -> std::tuple<ui32, double> {
            auto desc = client.Ls("/Root/olapAlterIdxSameSchemeId");
            UNIT_ASSERT_C(desc->Record.GetPathDescription().HasColumnTableDescription(), "expected column table path");
            const auto& schema = desc->Record.GetPathDescription().GetColumnTableDescription().GetSchema();
            for (auto&& idx : schema.GetIndexes()) {
                if (idx.GetName() == "idx_ngram" && idx.HasBloomNGrammFilter()) {
                    return std::make_tuple(idx.GetId(), idx.GetBloomNGrammFilter().GetFalsePositiveProbability());
                }
            }

            UNIT_ASSERT_C(false, "idx_ngram with BloomNGrammFilter not found");
            return std::make_tuple(0, 0.0);
        };

        const auto [idBefore, fppBefore] = readBloomNgramIndexIdAndFpp();
        UNIT_ASSERT_C(idBefore != 0, "index id must be assigned by schemeshard");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapAlterIdxSameSchemeId` ALTER INDEX idx_ngram SET (false_positive_probability = 0.06);
        )");

        const auto [idAfter, fppAfter] = readBloomNgramIndexIdAndFpp();
        UNIT_ASSERT_VALUES_EQUAL_C(idBefore, idAfter, "ALTER INDEX must update the same local OLAP index (stable scheme id), not drop+add a new index");
        UNIT_ASSERT_DOUBLES_EQUAL_C(fppAfter, 0.06, 1e-9, "fpp should change after ALTER INDEX");
        UNIT_ASSERT_C(fppBefore != fppAfter, "sanity: fpp actually changed");
    }

    Y_UNIT_TEST(LocalBloomIndexesCompatibleWithDictionaryEncoding, EUseQueryService) {
        const bool UseQueryService = (Arg<0>() == EUseQueryService::QueryService);
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableCsDictionaryEncoding(true);
        TKikimrRunner kikimr(settings);
        auto& client = kikimr.GetTestClient();

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableBloomWithDict`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8 ENCODING(DICT),
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapTableBloomWithDict`
            ADD INDEX idx_bloom LOCAL USING bloom_filter
                ON (resource_id)
                WITH (false_positive_probability = 0.01);
        )");

        ExecQuery(kikimr, UseQueryService, R"(
            --!syntax_v1
            ALTER TABLE `/Root/olapTableBloomWithDict`
            ADD INDEX idx_ngram LOCAL USING bloom_ngram_filter
                ON (resource_id)
                WITH (ngram_size = 3, false_positive_probability = 0.01, case_sensitive = true);
        )");

        {
            auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            auto showResult = session.ExecuteQuery(
                "SHOW CREATE TABLE `/Root/olapTableBloomWithDict`;",
                NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(showResult.IsSuccess(), showResult.GetIssues().ToString());
            UNIT_ASSERT(!showResult.GetResultSets().empty());
            NYdb::TResultSetParser parser(showResult.GetResultSet(0));
            UNIT_ASSERT_C(parser.TryNextRow(), "SHOW CREATE must return at least one row");
            TString createText = parser.ColumnParser(0).GetOptionalUtf8().value_or("");
            UNIT_ASSERT_C(createText.Contains("`resource_id` Utf8 ENCODING (DICT)") ||
                createText.Contains("resource_id Utf8 ENCODING (DICT)") ||
                createText.Contains("`resource_id` Utf8 ENCODING(DICT)") ||
                createText.Contains("resource_id Utf8 ENCODING(DICT)"),
                "SHOW CREATE should contain dictionary encoding for resource_id, got: " << createText);
            UNIT_ASSERT_C(
                createText.Contains("INDEX `idx_bloom` LOCAL USING bloom_filter") ||
                createText.Contains("INDEX idx_bloom LOCAL USING bloom_filter"),
                "SHOW CREATE should contain idx_bloom bloom filter definition, got: " << createText);
            UNIT_ASSERT_C(
                createText.Contains("INDEX `idx_ngram` LOCAL USING bloom_ngram_filter") ||
                createText.Contains("INDEX idx_ngram LOCAL USING bloom_ngram_filter"),
                "SHOW CREATE should contain idx_ngram bloom ngram definition, got: " << createText);
        }

        {
            auto desc = client.Ls("/Root/olapTableBloomWithDict");
            UNIT_ASSERT_C(desc->Record.GetPathDescription().HasColumnTableDescription(), "expected column table path");
            const auto& schema = desc->Record.GetPathDescription().GetColumnTableDescription().GetSchema();

            bool hasBloom = false;
            bool hasNgram = false;
            for (auto&& idx : schema.GetIndexes()) {
                if (idx.GetName() == "idx_bloom" && idx.HasBloomFilter()) {
                    hasBloom = true;
                } else if (idx.GetName() == "idx_ngram" && idx.HasBloomNGrammFilter()) {
                    hasNgram = true;
                }
            }

            UNIT_ASSERT_C(hasBloom, "idx_bloom should be present in table schema");
            UNIT_ASSERT_C(hasNgram, "idx_ngram should be present in table schema");
        }

        auto runDataQuery = [&](const TString& query) {
            auto result = kikimr.GetQueryClient().ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            if (!result.GetResultSets().empty()) {
                return FormatResultSetYson(result.GetResultSet(0));
            }

            return TString("[]");
        };

        runDataQuery(R"(
            --!syntax_v1
            UPSERT INTO `/Root/olapTableBloomWithDict` (timestamp, resource_id, uid) VALUES
                (Timestamp("2024-01-01T00:00:00Z"), "alpha", "u1"),
                (Timestamp("2024-01-01T00:00:01Z"), "beta", "u2"),
                (Timestamp("2024-01-01T00:00:02Z"), "alpha", "u3"),
                (Timestamp("2024-01-01T00:00:03Z"), "gamma", "u4");
        )");

        CompareYson(runDataQuery(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/olapTableBloomWithDict` WHERE resource_id = "alpha";
        )"), "[[2u]]");

        CompareYson(runDataQuery(R"(
            --!syntax_v1
            SELECT COUNT(*) FROM `/Root/olapTableBloomWithDict` WHERE resource_id LIKE "alp%";
        )"), "[[2u]]");
    }

    Y_UNIT_TEST(DataAndIndexBytesCounters) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        TKikimrRunner kikimr(settings);

        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));

        auto helper = TLocalHelper(kikimr);
        helper.CreateTestOlapStandaloneTable();

        // A MIN_MAX index gives compacted portions index blobs, so IndexBytes becomes non-zero.
        ExecQuery(kikimr, false, R"(ALTER OBJECT `/Root/olapTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=index_uid, TYPE=MIN_MAX,
            FEATURES=`{"column_name" : "uid"}`);)");

        for (ui32 i = 0; i < 5; ++i) {
            WriteTestData(kikimr, "/Root/olapTable", 1000000 + i * 100000, 300000000 + i * 100000, 10000);
        }
        // The default planner, tiling-s, merges so few portions only on request, and only in a standalone table. The shard
        // refreshes these counters before it applies a compaction, so the second one shows the result of the first.
        ExecQuery(kikimr, true, "ALTER TABLE `/Root/olapTable` COMPACT;");
        WriteTestData(kikimr, "/Root/olapTable", 1000000 + 5 * 100000, 300000000 + 5 * 100000, 10000);
        ExecQuery(kikimr, true, "ALTER TABLE `/Root/olapTable` COMPACT;");

        auto* runtime = kikimr.GetTestServer().GetRuntime();
        auto appCounters = GetServiceCounters(runtime->GetAppData().Counters, "tablets")
                               ->GetSubgroup("type", "ColumnShard")
                               ->GetSubgroup("category", "app");
        auto dataBytes = appCounters->GetCounter("SUM(ColumnShard/DataBytes)", false);
        auto indexBytes = appCounters->GetCounter("SUM(ColumnShard/IndexBytes)", false);

        // Index blobs are produced by compaction, and each shard's counters roll up into the SUM(...) aggregate
        // sensor only periodically, so poll until both surface.
        csController->WaitCondition(TDuration::Seconds(30), [&]() { return dataBytes->Val() > 0 && indexBytes->Val() > 0; });
        UNIT_ASSERT_GT(dataBytes->Val(), 0);
        UNIT_ASSERT_GT(indexBytes->Val(), 0);
    }

    Y_UNIT_TEST(DropColumnTableWithLocalIndexesViaDropTable, ELocalIndexAsSchemeObject) {
        const bool LocalIndexAsSchemeObject = (Arg<0>() == ELocalIndexAsSchemeObject::SchemeObjectEnabled);
        if (!LocalIndexAsSchemeObject) {
            return;
        }
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalIndexAsSchemeObject(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomFilterIndex(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        TKikimrRunner kikimr(settings);

        const TString createTableQuery = R"(
            --!syntax_v1
            CREATE TABLE `/Root/olapTableWithIndexes`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid),
                INDEX idx_bloom LOCAL USING bloom_filter ON (resource_id)
                    WITH (false_positive_probability = 0.01)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1))";

        ExecQuery(kikimr, false, createTableQuery);

        ExecQuery(kikimr, false, "DROP TABLE `/Root/olapTableWithIndexes`;");

        // After DROP TABLE, the local index children must be gone.
        auto& client = kikimr.GetTestClient();
        auto bloomDesc = client.Ls("/Root/olapTableWithIndexes/idx_bloom");
        UNIT_ASSERT_VALUES_EQUAL_C(
            bloomDesc->Record.GetSchemeStatus(),
            NKikimrScheme::StatusPathDoesNotExist,
            "idx_bloom should not exist after DROP TABLE, but got status: "
                << static_cast<int>(bloomDesc->Record.GetSchemeStatus()));
    }

    // Complex LIKE/ILIKE stay one Re2 match. With the shard flag the bloom-ngram index skips portions
    // that cannot contain the literal runs; results stay the same as with the flag off.
    // Index blobs are written by REPLACE, so the test does not wait for compaction.
    Y_UNIT_TEST(ComplexLikeNgramSkip) {
        auto run = [](const bool hintsEnabled, const bool caseSensitiveIndex) {
            auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
            settings.AppConfig.MutableFeatureFlags()->SetEnableCsPatternIndexHints(hintsEnabled);
            settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
            settings.AppConfig.MutableColumnShardConfig()->SetReaderClassName("SIMPLE");
            TKikimrRunner kikimr(settings);
            auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();

            ExecQuery(kikimr, true, R"(
                CREATE TABLE `/Root/complexLike` (
                    key Int32 NOT NULL,
                    value String NOT NULL,
                    PRIMARY KEY (key)
                )
                PARTITION BY HASH (key)
                WITH (STORE = COLUMN);
            )");
            ExecQuery(kikimr, true, TStringBuilder() << R"(
                ALTER TABLE `/Root/complexLike`
                ADD INDEX idx_ngram LOCAL USING bloom_ngram_filter
                    ON (value)
                    WITH (ngram_size = 3, false_positive_probability = 0.01, case_sensitive = )"
                << (caseSensitiveIndex ? "true" : "false") << ");");
            ExecQuery(kikimr, true, R"(
                ALTER OBJECT `/Root/complexLike` (TYPE TABLE) SET (
                    ACTION = UPSERT_OPTIONS,
                    `INSERT_OPTIONS.BUILD_INDEXES_ENABLED` = `true`
                );
            )");

            auto runDml = [&](const TString& query) {
                auto result = kikimr.GetQueryClient().ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            };
            runDml(R"(
                $rows = ListMap(ListFromRange(1, 201), ($x) -> { RETURN AsStruct($x AS item); });
                REPLACE INTO `/Root/complexLike` (key, value)
                SELECT CAST(item AS Int32) AS key,
                       "noise_" || CAST(item AS String) AS value
                FROM AS_TABLE($rows);
            )");
            // U+212A folds to k and U+017F folds to s in Re2. The bytes are not ASCII k/s.
            const TString kelvin("\xE2\x84\xAA\xE2\x84\xAA\xE2\x84\xAA", 9);
            const TString longS("\xC5\xBF\xC5\xBF\xC5\xBF", 6);
            runDml(TStringBuilder() << R"(
                REPLACE INTO `/Root/complexLike` (key, value) VALUES
                    (1001, "xx aaabbb yy"),
                    (1002, "bbb aaa"),
                    (1003, ")" << kelvin << R"("),
                    (1004, ")" << longS << R"("),
                    (1005, "(?s)qqq.*zzz"),
                    (1006, "aaab");
            )");

            // Two indexed nullable columns. The match for `b` sits in a portion where `a` has no
            // aaa/bbb at all, so a hint bound to the wrong column would skip that portion.
            ExecQuery(kikimr, true, R"(
                CREATE TABLE `/Root/complexLikeTwo` (
                    key Int32 NOT NULL,
                    a String,
                    b String,
                    PRIMARY KEY (key)
                )
                PARTITION BY HASH (key)
                WITH (STORE = COLUMN);
            )");
            for (const char* column : { "a", "b" }) {
                ExecQuery(kikimr, true, TStringBuilder() << R"(
                    ALTER TABLE `/Root/complexLikeTwo`
                    ADD INDEX idx_)" << column << R"( LOCAL USING bloom_ngram_filter
                        ON ()" << column << R"()
                        WITH (ngram_size = 3, false_positive_probability = 0.01, case_sensitive = )"
                    << (caseSensitiveIndex ? "true" : "false") << ");");
            }
            ExecQuery(kikimr, true, R"(
                ALTER OBJECT `/Root/complexLikeTwo` (TYPE TABLE) SET (
                    ACTION = UPSERT_OPTIONS,
                    `INSERT_OPTIONS.BUILD_INDEXES_ENABLED` = `true`
                );
            )");
            runDml(R"(
                $rows = ListMap(ListFromRange(1, 201), ($x) -> { RETURN AsStruct($x AS item); });
                REPLACE INTO `/Root/complexLikeTwo` (key, a, b)
                SELECT CAST(item AS Int32) AS key,
                       "noise_a_" || CAST(item AS String) AS a,
                       "noise_b_" || CAST(item AS String) AS b
                FROM AS_TABLE($rows);
            )");
            runDml(R"(
                REPLACE INTO `/Root/complexLikeTwo` (key, a, b) VALUES
                    (1001, "nothing here", "xx aaabbb yy"),
                    (1003, CAST(NULL AS String), CAST(NULL AS String));
            )");
            runDml(R"(
                REPLACE INTO `/Root/complexLikeTwo` (key, a, b) VALUES
                    (1002, "xx aaabbb yy", "nothing here");
            )");

            auto runScan = [&](const TString& query) {
                auto it = kikimr.GetTableClient().StreamExecuteScanQuery(query).GetValueSync();
                UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
                return StreamResultToYson(it);
            };
            CompareYson(R"([[1001]])",
                runScan(R"(SELECT key FROM `/Root/complexLike` WHERE value LIKE '%aaa%bbb%' ORDER BY key)"),
                "LIKE rows");
            CompareYson(R"([[1001]])",
                runScan(R"(SELECT key FROM `/Root/complexLike` WHERE value ILIKE '%AAA%bbb%' ORDER BY key)"),
                "ILIKE rows");
            // A k/s probe must not drop the folded characters. LIKE stays byte-exact.
            CompareYson(R"([[1003]])",
                runScan(R"(SELECT key FROM `/Root/complexLike` WHERE value ILIKE '%kkk%' ORDER BY key)"),
                "Kelvin ILIKE");
            CompareYson(R"([[1004]])",
                runScan(R"(SELECT key FROM `/Root/complexLike` WHERE value ILIKE '%sss%' ORDER BY key)"),
                "long-s ILIKE");
            CompareYson(R"([])",
                runScan(R"(SELECT key FROM `/Root/complexLike` WHERE value LIKE '%kkk%' ORDER BY key)"),
                "Kelvin LIKE");
            CompareYson(R"([[1005]])",
                runScan(R"(
                    $pattern = Udf(Re2::PatternFromLike)("qqq%zzz");
                    SELECT key FROM `/Root/complexLike`
                    WHERE Re2::Match($pattern, Re2::Options(true AS CaseSensitive, true AS Literal))(value)
                    ORDER BY key;
                )"),
                "literal Re2 options");
            // The pattern is anchored at the end. EndsWith("b") would reject "aaab":
            // the index stores ab\0, the probe is b\0\0.
            CompareYson(R"([[1006]])",
                runScan(R"(SELECT key FROM `/Root/complexLike` WHERE value LIKE '%aaa%b' ORDER BY key)"),
                "short suffix LIKE");
            {
                auto params = kikimr.GetTableClient().GetParamsBuilder().AddParam("$literal").Bool(true).Build().Build();
                auto it = kikimr.GetTableClient().StreamExecuteScanQuery(R"(
                    DECLARE $literal AS Bool;
                    $pattern = Udf(Re2::PatternFromLike)("qqq%zzz");
                    SELECT key FROM `/Root/complexLike`
                    WHERE Re2::Match($pattern, Re2::Options(true AS CaseSensitive, $literal AS Literal))(value)
                    ORDER BY key;
                )", params).GetValueSync();
                UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
                CompareYson(R"([[1005]])", StreamResultToYson(it), "parameter Literal option");
            }
            CompareYson(R"([[1005]])",
                runScan(R"(
                    $pattern = Udf(Re2::PatternFromLike)("qqq%zzz");
                    SELECT key FROM `/Root/complexLike`
                    WHERE Re2::Match($pattern, Re2::Options(
                        CAST(NULL AS Bool?), CAST(NULL AS Bool?), CAST(NULL AS Bool?), CAST(NULL AS Bool?),
                        CAST(NULL AS Uint64?), true, CAST(NULL AS Bool?), CAST(NULL AS Bool?), CAST(NULL AS Bool?), true
                    ))(value)
                    ORDER BY key;
                )"),
                "positional Literal option");
            CompareYson(R"([[1005]])",
                runScan(R"(
                    $pattern = Udf(Re2::PatternFromLike)("qqq%zzz");
                    $safe = Re2::Options(true AS CaseSensitive);
                    $unsafe = Re2::Options(true AS CaseSensitive, true AS Literal);
                    SELECT key FROM `/Root/complexLike`
                    WHERE Re2::Match($pattern, IF(false, $safe, $unsafe))(value)
                    ORDER BY key;
                )"),
                "conditional Literal option");
            // Positional Re2::Options with only CaseSensitive (10th argument) set is a plain LIKE.
            // If the UDF argument order ever drifts, this row disappears or the probe below stops skipping.
            CompareYson(R"([[1001]])",
                runScan(R"(
                    $pattern = Udf(Re2::PatternFromLike)("%aaa%bbb%");
                    SELECT key FROM `/Root/complexLike`
                    WHERE Re2::Match($pattern, Re2::Options(
                        CAST(NULL AS Bool?), CAST(NULL AS Bool?), CAST(NULL AS Bool?), CAST(NULL AS Bool?),
                        CAST(NULL AS Uint64?), CAST(NULL AS Bool?), CAST(NULL AS Bool?), CAST(NULL AS Bool?),
                        CAST(NULL AS Bool?), true
                    ))(value)
                    ORDER BY key;
                )"),
                "positional CaseSensitive option");

            // The hint names the kernel argument of the matched column, not argument 0.
            CompareYson(R"([[1001]])",
                runScan(R"(SELECT key FROM `/Root/complexLikeTwo` WHERE b LIKE '%aaa%bbb%' ORDER BY key)"),
                "second indexed column");
            CompareYson(R"([[1002]])",
                runScan(R"(SELECT key FROM `/Root/complexLikeTwo` WHERE a LIKE '%aaa%bbb%' ORDER BY key)"),
                "first indexed column");
            // LIKE is a plain Bool in YDB: Re2.Match takes String? and returns false for NULL.
            // A projected match gets no checker, and the NULL row reads false with or without an index.
            CompareYson(R"([[1001;"true"];[1002;"false"];[1003;"false"]])",
                runScan(R"(
                    SELECT key, COALESCE(CAST(b LIKE '%aaa%bbb%' AS String), "null") AS matched
                    FROM `/Root/complexLikeTwo` WHERE key >= 1001 ORDER BY key
                )"),
                "projected nullable match");
            // The match is never NULL, so COALESCE(match, true) is folded to the bare match.
            // The hint stays sound: the NULL row is false either way.
            CompareYson(R"([[1001]])",
                runScan(R"(
                    SELECT key FROM `/Root/complexLikeTwo`
                    WHERE key >= 1001 AND COALESCE(b LIKE '%aaa%bbb%', true) ORDER BY key
                )"),
                "coalesce true");

            const ui64 skipBefore = csController->GetIndexesSkippingOnSelect().Val();
            CompareYson(R"([[0u]])",
                runScan(R"(SELECT COUNT(*) FROM `/Root/complexLike` WHERE value LIKE '%zzz%qqq%')"),
                "absent LIKE");
            const ui64 likeSkipped = csController->GetIndexesSkippingOnSelect().Val() - skipBefore;

            const ui64 ilikeBefore = csController->GetIndexesSkippingOnSelect().Val();
            CompareYson(R"([[0u]])",
                runScan(R"(SELECT COUNT(*) FROM `/Root/complexLike` WHERE value ILIKE '%ZZZ%qqq%')"),
                "absent ILIKE");
            const ui64 ilikeSkipped = csController->GetIndexesSkippingOnSelect().Val() - ilikeBefore;

            // The index on the second column is live: an absent probe on `b` skips portions.
            const ui64 secondBefore = csController->GetIndexesSkippingOnSelect().Val();
            CompareYson(R"([[0u]])",
                runScan(R"(SELECT COUNT(*) FROM `/Root/complexLikeTwo` WHERE b LIKE '%zzz%qqq%')"),
                "absent LIKE on second column");
            const ui64 secondSkipped = csController->GetIndexesSkippingOnSelect().Val() - secondBefore;
            return std::make_tuple(likeSkipped, ilikeSkipped, secondSkipped);
        };

        const auto [insensitiveLike, insensitiveIlike, insensitiveSecond] = run(true, false);
        UNIT_ASSERT_C(insensitiveLike > 0, "case-insensitive ngram did not skip for LIKE");
        UNIT_ASSERT_C(insensitiveIlike > 0, "case-insensitive ngram did not skip for ILIKE");
        UNIT_ASSERT_C(insensitiveSecond > 0, "case-insensitive ngram on the second column did not skip");

        const auto [sensitiveLike, sensitiveIlike, sensitiveSecond] = run(true, true);
        UNIT_ASSERT_C(sensitiveLike > 0, "case-sensitive ngram did not skip for LIKE");
        UNIT_ASSERT_VALUES_EQUAL(sensitiveIlike, 0);
        UNIT_ASSERT_C(sensitiveSecond > 0, "case-sensitive ngram on the second column did not skip");

        const auto [disabledLike, disabledIlike, disabledSecond] = run(false, false);
        UNIT_ASSERT_VALUES_EQUAL(disabledLike, 0);
        UNIT_ASSERT_VALUES_EQUAL(disabledIlike, 0);
        UNIT_ASSERT_VALUES_EQUAL(disabledSecond, 0);
    }

    static void AssertMinMaxIndexQueryWithNulls(const TString& query, const TString& expected, const bool expectIndexSkip) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        TKikimrRunner kikimr(settings);
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();

        ExecQuery(kikimr, true, R"(
            CREATE TABLE `/Root/minMaxNullUnderNot` (
                key Int32 NOT NULL,
                a Int32,
                b Int32 NOT NULL,
                PRIMARY KEY (key),
                INDEX a_mm LOCAL USING min_max ON (a)
            ) PARTITION BY HASH (key) WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        )");
        ExecQuery(kikimr, true, R"(
            ALTER OBJECT `/Root/minMaxNullUnderNot` (TYPE TABLE) SET
                (ACTION=UPSERT_OPTIONS, `INSERT_OPTIONS.BUILD_INDEXES_ENABLED`=`true`);
        )");
        ExecQuery(kikimr, true, R"(
            REPLACE INTO `/Root/minMaxNullUnderNot` (key, a, b) VALUES
                (1, CAST(NULL AS Int32?), 0), (2, 1, 0), (3, 1, 7);
        )");

        const intptr_t skipBefore = csController->GetIndexesSkippingOnSelect().Val();
        auto result = kikimr.GetQueryClient().ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        CompareYson(FormatResultSetYson(result.GetResultSet(0)), expected);
        UNIT_ASSERT_VALUES_EQUAL_C(csController->GetIndexesSkippingOnSelect().Val() > skipBefore, expectIndexSkip, query);
    }

    Y_UNIT_TEST(MinMaxIndexRejectsMissingValue) {
        AssertMinMaxIndexQueryWithNulls(R"(
            SELECT COUNT(*) FROM `/Root/minMaxNullUnderNot` WHERE a = 5;
        )", "[[0u]]", true);
    }

    Y_UNIT_TEST(MinMaxIndexPreservesNullUnderNotOr) {
        AssertMinMaxIndexQueryWithNulls(R"(
            SELECT key FROM `/Root/minMaxNullUnderNot`
            WHERE NOT (a = 5 OR b = 7) ORDER BY key;
        )", "[[2]]", false);
    }

    Y_UNIT_TEST(MinMaxIndexUnderNotCoalesceFalse) {
        AssertMinMaxIndexQueryWithNulls(R"(
            SELECT key FROM `/Root/minMaxNullUnderNot`
            WHERE NOT COALESCE(a = 5, false) ORDER BY key;
        )", "[[1];[2];[3]]", true);
    }

    Y_UNIT_TEST(MinMaxIndexUnderNotCoalesceFalseAnd) {
        AssertMinMaxIndexQueryWithNulls(R"(
            SELECT key FROM `/Root/minMaxNullUnderNot`
            WHERE NOT (COALESCE(a = 5, false) AND b = 0) ORDER BY key;
        )", "[[1];[2];[3]]", true);
    }

    Y_UNIT_TEST(MinMaxIndexUnderNotCoalesceFalseAndWithNullComparison) {
        AssertMinMaxIndexQueryWithNulls(R"(
            SELECT key FROM `/Root/minMaxNullUnderNot`
            WHERE NOT (COALESCE(a = 1, false) AND b = 0) ORDER BY key;
        )", "[[1];[3]]", false);
    }

    Y_UNIT_TEST(MinMaxIndexUnderCoalesceFalseOr) {
        AssertMinMaxIndexQueryWithNulls(R"(
            SELECT key FROM `/Root/minMaxNullUnderNot`
            WHERE COALESCE(a = 5, false) OR b = 7 ORDER BY key;
        )", "[[3]]", true);
    }

    Y_UNIT_TEST(MinMaxIndexUnderNotAndNotNull) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        TKikimrRunner kikimr(settings);
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();

        ExecQuery(kikimr, true, R"(
            CREATE TABLE `/Root/minMaxNotNullUnderNot` (
                key Int32 NOT NULL,
                a Int32 NOT NULL,
                payload String NOT NULL,
                PRIMARY KEY (key),
                INDEX a_mm LOCAL USING min_max ON (a)
            ) PARTITION BY HASH (key) WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        )");
        ExecQuery(kikimr, true, R"(
            ALTER OBJECT `/Root/minMaxNotNullUnderNot` (TYPE TABLE) SET
                (ACTION=UPSERT_OPTIONS, `INSERT_OPTIONS.BUILD_INDEXES_ENABLED`=`true`);
        )");
        ExecQuery(kikimr, true, R"(
            REPLACE INTO `/Root/minMaxNotNullUnderNot` (key, a, payload) VALUES
                (1, 1, "x"), (2, 4, "x");
        )");

        const intptr_t skipBefore = csController->GetIndexesSkippingOnSelect().Val();
        auto result = kikimr.GetQueryClient().ExecuteQuery(R"(
            SELECT key FROM `/Root/minMaxNotNullUnderNot`
            WHERE NOT (a = 5 AND payload = "x") ORDER BY key;
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        CompareYson(FormatResultSetYson(result.GetResultSet(0)), "[[1];[2]]");
        UNIT_ASSERT(csController->GetIndexesSkippingOnSelect().Val() > skipBefore);
    }

    Y_UNIT_TEST(IlikeAfterIndexCaseActualization) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableCsPatternIndexHints(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableLocalBloomNgramFilterIndex(true);
        settings.AppConfig.MutableColumnShardConfig()->SetReaderClassName("SIMPLE");
        TKikimrRunner kikimr(settings);
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();

        ExecQuery(kikimr, true, R"(
            CREATE TABLE `/Root/ilikeCaseAlter` (
                key Int32 NOT NULL,
                value String NOT NULL,
                PRIMARY KEY (key)
            )
            PARTITION BY HASH (key)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        )");
        ExecQuery(kikimr, true, R"(
            ALTER TABLE `/Root/ilikeCaseAlter`
            ADD INDEX idx LOCAL USING bloom_ngram_filter
                ON (value)
                WITH (ngram_size = 3, false_positive_probability = 0.01, case_sensitive = true);
        )");
        ExecQuery(kikimr, true, R"(
            ALTER OBJECT `/Root/ilikeCaseAlter` (TYPE TABLE) SET (
                ACTION = UPSERT_OPTIONS,
                `INSERT_OPTIONS.BUILD_INDEXES_ENABLED` = `true`
            );
        )");
        ExecQuery(kikimr, true, R"(
            REPLACE INTO `/Root/ilikeCaseAlter` (key, value) VALUES (1, "AAABBB");
        )");

        auto tableClient = kikimr.GetTableClient();
        auto runScan = [&](const TString& query) {
            auto it = tableClient.StreamExecuteScanQuery(query).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            return StreamResultToYson(it);
        };
        const TString indexCountQuery = R"(
            SELECT COUNT(*) AS cnt FROM `/Root/ilikeCaseAlter/.sys/primary_index_stats`
            WHERE EntityName = "idx"
        )";
        csController->WaitCondition(TDuration::Minutes(2), [&]() {
            return runScan(indexCountQuery) == "[[1u]]";
        });

        ExecQuery(kikimr, true, R"(
            ALTER TABLE `/Root/ilikeCaseAlter` ALTER INDEX idx SET (case_sensitive = false);
        )");
        const TString ilikeQuery = R"(
            SELECT key FROM `/Root/ilikeCaseAlter` WHERE value ILIKE '%aaa%bbb%'
        )";
        CompareYson(R"([[1]])", runScan(ilikeQuery));

        ExecQuery(kikimr, true, R"(
            ALTER OBJECT `/Root/ilikeCaseAlter` (TYPE TABLE) SET (
                ACTION = UPSERT_OPTIONS,
                SCHEME_NEED_ACTUALIZATION = `true`
            );
        )");
        csController->WaitActualization(TDuration::Minutes(2), /*waitWrites=*/true);
        AdvancePlanStep(kikimr);

        CompareYson(R"([[1u]])", runScan(indexCountQuery));
        CompareYson(R"([[1]])", runScan(ilikeQuery));
    }
}

}   // namespace NKikimr::NKqp
