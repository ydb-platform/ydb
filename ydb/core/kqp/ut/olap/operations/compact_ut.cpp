#include <ydb/core/kqp/ut/common/columnshard.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {

namespace {

// Schema versions of the active portions of `/Root/ColumnTable`.
std::vector<ui64> GetPortionSchemaVersions(TTestHelper& helper) {
    auto result = helper.GetKikimr().GetQueryClient()
                      .ExecuteQuery(R"(
                          SELECT Details FROM `/Root/ColumnTable/.sys/primary_index_portion_stats` WHERE Activity = 1 ORDER BY PortionId
                      )", NYdb::NQuery::TTxControl::BeginTx().CommitTx())
                      .GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    std::vector<ui64> versions;
    NYdb::TResultSetParser parser(result.GetResultSet(0));
    while (parser.TryNextRow()) {
        NJson::TJsonValue details;
        UNIT_ASSERT(NJson::ReadJsonTree(TString(*parser.ColumnParser("Details").GetOptionalUtf8()), &details));
        versions.push_back(details["schema_version"].GetUIntegerRobust());
    }
    return versions;
}

// Active portions of `/Root/ColumnTable` that store chunks of the column `columnName` (named by the portion's own schema).
ui64 CountPortionsWithColumn(TTestHelper& helper, const TString& columnName) {
    auto result = helper.GetKikimr().GetQueryClient()
                      .ExecuteQuery(TStringBuilder() << "SELECT COUNT(DISTINCT PortionId) FROM `/Root/ColumnTable/.sys/primary_index_stats` "
                                                     << "WHERE Activity = 1 AND EntityName = \"" << columnName << "\"",
                          NYdb::NQuery::TTxControl::BeginTx().CommitTx())
                      .GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    NYdb::TResultSetParser parser(result.GetResultSet(0));
    UNIT_ASSERT(parser.TryNextRow());
    return parser.ColumnParser(0).GetUint64();
}

void Compact(TTestHelper& helper, const bool cascade) {
    auto result = helper.GetKikimr().GetQueryClient()
                      .ExecuteQuery(TStringBuilder() << "ALTER TABLE `/Root/ColumnTable` COMPACT WITH (CASCADE = " << (cascade ? "true" : "false") << ")",
                          NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ClientTimeout(TDuration::Seconds(120)))
                      .GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
}

}   // namespace

Y_UNIT_TEST_SUITE(KqpOlapCompact) {
    // ALTER TABLE ... COMPACT WITH (CASCADE = true) on a column table also rewrites every portion to the current
    // schema (the chunks of a dropped column go, an added column gets none: its default is applied on read) and
    // completes only once that is done.
    Y_UNIT_TEST(CascadeActualizesSchema) {
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideTasksActualizationLag(TDuration::Zero());

        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.FeatureFlags.SetEnableForcedColumnCompactions(true);
        TTestHelper testHelper(settings);

        TVector<TTestHelper::TColumnSchema> schema = {
            TTestHelper::TColumnSchema().SetName("Key").SetType(NScheme::NTypeIds::Uint64).SetNullable(false),
            TTestHelper::TColumnSchema().SetName("Value").SetType(NScheme::NTypeIds::Utf8),
        };
        TTestHelper::TColumnTable table;
        table.SetName("/Root/ColumnTable").SetPrimaryKey({ "Key" }).SetSchema(schema);
        testHelper.CreateTable(table);
        testHelper.ExecuteQuery(R"(
            ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (
                ACTION=UPSERT_OPTIONS,
                `COMPACTION_PLANNER.CLASS_NAME`=`tiling++`,
                `COMPACTION_PLANNER.FEATURES`=`{"accumulator_portion_size_limit": 1, "last_level_compaction_portions": 2, "aging_enabled": false}`
            );
        )");

        for (ui32 i = 0; i < 4; ++i) {
            TTestHelper::TUpdatesBuilder updates(table.GetArrowSchema(schema));
            for (ui64 key = 0; key < 1000; ++key) {
                updates.AddRow().Add(key).Add("value");
            }
            testHelper.BulkUpsert(table, updates);
        }
        Compact(testHelper, /*cascade=*/false);
        const auto versionsBefore = GetPortionSchemaVersions(testHelper);
        UNIT_ASSERT(!versionsBefore.empty());
        const ui64 oldVersion = *std::max_element(versionsBefore.begin(), versionsBefore.end());

        // New schema versions: without CASCADE the existing portions are left as they are, dropped column included.
        testHelper.ExecuteQuery("ALTER TABLE `/Root/ColumnTable` ADD COLUMN Extra Uint64;");
        testHelper.ExecuteQuery("ALTER TABLE `/Root/ColumnTable` DROP COLUMN Value;");
        Compact(testHelper, /*cascade=*/false);
        UNIT_ASSERT_EQUAL(GetPortionSchemaVersions(testHelper), versionsBefore);
        UNIT_ASSERT_VALUES_EQUAL(CountPortionsWithColumn(testHelper, "Value"), versionsBefore.size());

        Compact(testHelper, /*cascade=*/true);
        const auto versionsAfter = GetPortionSchemaVersions(testHelper);
        UNIT_ASSERT(!versionsAfter.empty());
        for (const ui64 version : versionsAfter) {
            UNIT_ASSERT_GT(version, oldVersion);
        }
        // the dropped column's chunks are gone; the added column has none and reads as its default
        UNIT_ASSERT_VALUES_EQUAL(CountPortionsWithColumn(testHelper, "Value"), 0);
        UNIT_ASSERT_VALUES_EQUAL(CountPortionsWithColumn(testHelper, "Extra"), 0);
        testHelper.ReadData("SELECT COUNT(*) FROM `/Root/ColumnTable` WHERE Extra IS NULL", "[[1000u]]");
    }

    Y_UNIT_TEST(CascadeActualizesSubColumnsDenseEncoding) {
        auto csController = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        csController->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        csController->SetOverrideTasksActualizationLag(TDuration::Zero());
        csController->DisableBackground(NYDBTest::ICSController::EBackground::Compaction);

        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.FeatureFlags.SetEnableForcedColumnCompactions(true);
        settings.AppConfig.MutableColumnShardConfig()->SetReaderClassName("TRIVIAL");
        TTestHelper testHelper(settings);

        testHelper.ExecuteQuery(R"(
            CREATE TABLE `/Root/ColumnTable` (Col1 Uint64 NOT NULL, Col2 JsonDocument, PRIMARY KEY (Col1))
            PARTITION BY HASH(Col1) WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
        )");
        testHelper.ExecuteQuery(R"(
            ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2,
                `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`, `OTHERS_ALLOWED_FRACTION`=`0`,
                `DENSE_ENCODING_VERSION`=`0`);
        )");
        testHelper.ExecuteQuery(R"(
            UPSERT INTO `/Root/ColumnTable` (Col1, Col2) VALUES
                (1u, JsonDocument('{"a":"one"}')), (2u, JsonDocument('{"a":"two"}'));
        )");
        const TString select = "SELECT Col1, Col2 FROM `/Root/ColumnTable` ORDER BY Col1";
        const TString expected = R"([[1u;["{\"a\":\"one\"}"]];[2u;["{\"a\":\"two\"}"]]])";
        testHelper.ReadDataExecQuery(select, expected);
        const auto versionsBefore = GetPortionSchemaVersions(testHelper);
        UNIT_ASSERT_VALUES_EQUAL(versionsBefore.size(), 1);

        testHelper.ExecuteQuery(R"(
            ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2,
                `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`, `OTHERS_ALLOWED_FRACTION`=`0`,
                `DENSE_ENCODING_VERSION`=`1`);
        )");
        csController->EnableBackground(NYDBTest::ICSController::EBackground::Compaction);
        Compact(testHelper, /*cascade=*/true);
        const auto versionsAfter = GetPortionSchemaVersions(testHelper);
        UNIT_ASSERT_VALUES_EQUAL(versionsAfter.size(), 1);
        UNIT_ASSERT_GT(versionsAfter.front(), versionsBefore.front());
        testHelper.ReadDataExecQuery(select, expected);
    }
}

}   // namespace NKikimr::NKqp
