#include <ydb/public/lib/idx_test/idx_test.h>
#include <ydb/public/lib/idx_test/idx_test_stress_generator.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

using namespace NYdb;
using namespace NYdb::NTable;
using namespace NKikimr::NKqp;
using namespace NIdxTest;

struct TRunSettings {
    const bool PkOverlap;
    const bool IndexOverlap;
    const bool WithDataColumn;
    const bool UniqIndex;
};

static const TString TABLE_PATH = "Root/TestIdx";

static void RunTest(ui32 shardsCount, ui32 rowsCount, ui32 indexCount, const TRunSettings& settings) {
    bool pkOverlap = settings.PkOverlap;
    bool indexOverlap = settings.IndexOverlap;
    bool withDataColumn = settings.WithDataColumn;
    bool uniqIndex = settings.UniqIndex;

    TKikimrRunner kikimr;

    auto driver = NYdb::TDriver(
        TDriverConfig()
            .SetEndpoint(kikimr.GetEndpoint()));

    auto uploader = CreateUploader(driver, TABLE_PATH, TUploaderParams{shardsCount});

    static const TString keyColumnName = "key";
    auto builder = TTableBuilder()
        .AddNullableColumn(keyColumnName, EPrimitiveType::Uint64);

    std::vector<std::string> pks;
    pks.push_back(keyColumnName);

    std::vector<std::string> dataColumn;
    if (withDataColumn) {
        dataColumn.push_back("value");
    }

    for (ui32 i = 0; i < indexCount; i++) {
        TStringStream ss;
        ss << "index_" << i;
        if (uniqIndex && i == 0) {
            builder.AddNullableColumn(ss.Str(), EPrimitiveType::Int8);
        } else {
            builder.AddNullableColumn(ss.Str(), EPrimitiveType::Utf8);
        }


        if (!pkOverlap) {
            if (uniqIndex) {
                builder.AddUniqueSecondaryIndex(ss.Str() + "_name", std::vector<std::string>{ss.Str()}, dataColumn);
            } else {
                builder.AddSecondaryIndex(ss.Str() + "_name", std::vector<std::string>{ss.Str()}, dataColumn);
            }
        } else {
            if (uniqIndex) {
                builder.AddUniqueSecondaryIndex(ss.Str() + "_name", std::vector<std::string>{ss.Str(), keyColumnName}, dataColumn);
            } else {
                builder.AddSecondaryIndex(ss.Str() + "_name", std::vector<std::string>{ss.Str(), keyColumnName}, dataColumn);
            }
        }
        if (indexOverlap) {
            pks.push_back(ss.Str());
        }
    }
    builder.AddNullableColumn("value", EPrimitiveType::Uint32);

    builder.SetPrimaryKeyColumns(pks);
    uploader->Run(CreateDataProvider(rowsCount, shardsCount, builder.Build()));
    auto workLoader = CreateWorkLoader(driver);
    ui32 stms =
        IWorkLoader::LC_UPDATE |
        IWorkLoader::LC_UPSERT |
        IWorkLoader::LC_REPLACE |
        IWorkLoader::LC_INSERT |
        IWorkLoader::LC_UPDATE_ON |
        IWorkLoader::LC_DELETE_ON |
        IWorkLoader::LC_DELETE;
    workLoader->Run(TABLE_PATH, stms, IWorkLoader::TRunSettings{rowsCount, 5, 1});
    auto checker = CreateChecker(driver);
    checker->Run(TABLE_PATH);
    driver.Stop(true);
}

Y_UNIT_TEST_SUITE(YdbIndexTable) {
    Y_UNIT_TEST(StressRejectsHiddenColumnExpressions) {
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableDefaultFromExpression(true);
        config.MutableFeatureFlags()->SetEnableGeneratedStored(true);
        TKikimrRunner kikimr(TKikimrSettings(config).SetWithSampleTables(false));
        auto& driver = *kikimr.GetDriverMut();
        auto client = kikimr.GetQueryClient();
        auto create = [&](const char* sql) {
            auto result = client.ExecuteQuery(sql, NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        create(R"(
            CREATE TABLE `/Root/Expr` (
                k Int32 NOT NULL,
                v Uint64 DEFAULT RandomNumber(1) * 0ul + 42ul,
                PRIMARY KEY (k)
            );
        )");
        create(R"(
            CREATE TABLE `/Root/Generated` (
                k Int32 NOT NULL,
                g Int32 GENERATED ALWAYS AS (k + 1) STORED,
                PRIMARY KEY (k)
            );
        )");

        TStressSettings settings;
        settings.Transactions = 1;
        settings.RequireIndex = false;
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunStress(driver, "/Root/Expr", settings),
            NStatusHelpers::TYdbErrorException, "DEFAULT expressions");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunStress(driver, "/Root/Generated", settings),
            NStatusHelpers::TYdbErrorException, "generated columns");
    }

    Y_UNIT_TEST(StressRequiresIndexOnlyForFinalCheck) {
        TKikimrRunner kikimr;
        auto& driver = *kikimr.GetDriverMut();
        auto session = kikimr.GetTableClient().CreateSession().ExtractValueSync().GetSession();
        const TString path = "/Root/NoIndex";
        const auto created = session.ExecuteSchemeQuery(
            "CREATE TABLE `/Root/NoIndex` (k Int32 NOT NULL, v Int32, PRIMARY KEY (k));").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        TStressSettings settings;
        settings.Transactions = settings.MaxOperations = settings.MaxRows = 1;
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunStress(driver, path, settings), yexception, "No synchronous secondary indexes");

        settings.RequireIndex = false;
        UNIT_ASSERT_NO_EXCEPTION(RunStress(driver, path, settings));
        settings.RequireIndex = true;
        settings.OnlineIndexes = 1;
        const auto report = RunStress(driver, path, settings);
        UNIT_ASSERT_VALUES_EQUAL(report["built_indexes"].GetUInteger(), 1);
    }

    Y_UNIT_TEST(StressRejectsDuplicateUniqueIndexWithoutRetry) {
        TKikimrRunner kikimr;
        auto& driver = *kikimr.GetDriverMut();
        auto session = kikimr.GetTableClient().CreateSession().ExtractValueSync().GetSession();
        const TString path = "/Root/DuplicateIndexKeys";
        const auto created = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/DuplicateIndexKeys` (
                k Int32 NOT NULL, u Int32, PRIMARY KEY (k)
            );
        )").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        // The stress key pool is nonnegative, so DML cannot remove this conflict.
        const auto inserted = kikimr.GetQueryClient().ExecuteQuery(
            "UPSERT INTO `/Root/DuplicateIndexKeys` (k, u) VALUES (-1, 7), (-2, 7);",
            NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());

        TStressSettings settings;
        settings.Workers = 1;
        settings.Transactions = 4;
        settings.MaxOperations = settings.MaxRows = 1;
        settings.OnlineUniqueIndexes = 1;
        const auto before = session.DescribeTable(path).ExtractValueSync();
        UNIT_ASSERT_C(before.IsSuccess(), before.GetIssues().ToString());
        // Choose a workload whose first build is ON (u). A key containing k
        // would be unique by construction and would never exercise rejection.
        NStress::TGenerator generator(path, before.GetTableDescription(), settings);
        for (settings.Seed = 0; settings.Seed < 100; ++settings.Seed) {
            const auto index = generator.MakeIndex(TFastRng64(settings.Seed).GenRand(), true);
            if (index.GetIndexColumns() == std::vector<std::string>{"u"}) {
                break;
            }
        }
        UNIT_ASSERT(settings.Seed < 100);
        const auto report = RunStress(driver, path, settings);
        UNIT_ASSERT_VALUES_EQUAL(report["index_build_attempts"].GetUInteger(), 1);
        UNIT_ASSERT_VALUES_EQUAL(report["rejected_unique_builds"].GetUInteger(), 1);
        UNIT_ASSERT_VALUES_EQUAL(report["built_indexes"].GetUInteger(), 0);
        UNIT_ASSERT(report["committed"].GetUInteger() > 0);
        UNIT_ASSERT_VALUES_EQUAL(report["committed"].GetUInteger() + report["aborted"].GetUInteger()
            + report["key_conflicts"].GetUInteger(), settings.Transactions);
        const auto after = session.DescribeTable(path).ExtractValueSync();
        UNIT_ASSERT_C(after.IsSuccess(), after.GetIssues().ToString());
        UNIT_ASSERT(after.GetTableDescription().GetIndexDescriptions().empty());
        CreateChecker(driver)->Run(path, IChecker::EIndexScope::SynchronousAllowEmpty);
    }

    Y_UNIT_TEST(StressTransfersReleasedUniqueKeys) {
        TKikimrRunner kikimr;
        auto& driver = *kikimr.GetDriverMut();
        auto client = kikimr.GetQueryClient();
        const TString path = "/Root/Transfer";
        const auto created = client.ExecuteQuery(R"(
            CREATE TABLE `/Root/Transfer` (
                tenant Int32 NOT NULL, k Int32 NOT NULL, u Int32, c Int32,
                PRIMARY KEY (tenant, k),
                INDEX uq GLOBAL UNIQUE SYNC ON (tenant, u) COVER (c)
            );
        )", NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        TStressSettings settings;
        settings.Transactions = 1;
        settings.UniqueReuse = 100;
        settings.SerialDuplicates = settings.Returning = 0;
        const auto report = RunStress(driver, path, settings);
        // On an empty table with one writer a conflict cannot be legitimate.
        UNIT_ASSERT_VALUES_EQUAL(report["unique_reuse_transactions"].GetUInteger(), 1);
        UNIT_ASSERT_VALUES_EQUAL(report["committed_unique_reuse"].GetUInteger(), 1);
        UNIT_ASSERT(report["UPDATE"].GetUInteger() >= 2);
        UNIT_ASSERT(report["INSERT"].GetUInteger() >= 1);
        const auto result = client.ExecuteQuery("SELECT * FROM `/Root/Transfer`;",
            NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 3);
        CreateChecker(driver)->Run(path, IChecker::EIndexScope::Synchronous);
    }

    Y_UNIT_TEST(StressDuplicatesWithSerialInUniqueKeyAndCover) {
        TKikimrRunner kikimr;
        auto& driver = *kikimr.GetDriverMut();
        auto client = kikimr.GetQueryClient();
        const TString path = "/Root/SerialDuplicates";
        const auto created = client.ExecuteQuery(R"(
            CREATE TABLE `/Root/SerialDuplicates` (
                k Int32 NOT NULL, d Serial, p Int32 NOT NULL,
                PRIMARY KEY (k),
                INDEX uq GLOBAL UNIQUE SYNC ON (d) COVER (p),
                INDEX ix GLOBAL SYNC ON (p) COVER (d)
            );
        )", NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        TStressSettings settings;
        settings.Transactions = 1;
        settings.UniqueReuse = 0;
        settings.SerialDuplicates = settings.Returning = 100;
        const auto report = RunStress(driver, path, settings);
        UNIT_ASSERT_VALUES_EQUAL(report["serial_duplicates_transactions"].GetUInteger(), 1);
        UNIT_ASSERT_VALUES_EQUAL(report["committed_serial_duplicates"].GetUInteger(), 1);
        const auto upserts = report["UPSERT"].GetUInteger();
        UNIT_ASSERT(upserts > 0);
        UNIT_ASSERT_VALUES_EQUAL(report["serial_duplicates_returning"].GetUInteger(), upserts);
        UNIT_ASSERT_VALUES_EQUAL(report["duplicate_pk_rows"].GetUInteger(), 3 * upserts);
        UNIT_ASSERT_VALUES_EQUAL(report["omitted_serial_cells"].GetUInteger(), 4 * upserts);
        const auto result = client.ExecuteQuery("SELECT * FROM `/Root/SerialDuplicates`;",
            NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 1);
        CreateChecker(driver)->Run(path, IChecker::EIndexScope::Synchronous);
    }

    Y_UNIT_TEST(InteractiveStressWithOnlineBuild) {
        TKikimrRunner kikimr;
        auto& driver = *kikimr.GetDriverMut();
        auto session = kikimr.GetTableClient().CreateSession().ExtractValueSync().GetSession();
        const TString path = "/Root/Stress";
        const auto created = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/Stress` (
                tenant Uint64 NOT NULL,
                id Utf8,
                u Int32,
                c Int32 DEFAULT 42,
                d Serial,
                payload Utf8,
                PRIMARY KEY (tenant, id),
                INDEX uq GLOBAL UNIQUE SYNC ON (tenant, u) COVER (c, d),
                INDEX ix GLOBAL SYNC ON (c, tenant) COVER (u)
            ) WITH (PARTITION_AT_KEYS = ((8)));
        )").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        TStressSettings settings;
        settings.Seed = 42;
        settings.Transactions = 100;
        settings.Workers = 3;
        settings.KeyPoolSize = 16;
        settings.OnlineIndexes = 1;
        // Keep RETURNING frequent enough to check successful requests in this short run.
        settings.Returning = 30;
        auto report = RunStress(driver, path, settings);
        UNIT_ASSERT_VALUES_EQUAL(report["built_indexes"].GetUInteger(), 1);
        UNIT_ASSERT(report["committed"].GetUInteger() > 0);
        UNIT_ASSERT_VALUES_EQUAL(report["committed"].GetUInteger() + report["aborted"].GetUInteger()
            + report["key_conflicts"].GetUInteger(), settings.Transactions);
        UNIT_ASSERT(report["successful_returning"].GetUInteger() > 0);
        UNIT_ASSERT(report["successful_returning"].GetUInteger() <= report["returning"].GetUInteger());
        UNIT_ASSERT(report["transactions_reusing_pk"].GetUInteger() <= settings.Transactions);
        UNIT_ASSERT(report["dml_started_during_build"].GetUInteger() <= report["dml"].GetUInteger());
        UNIT_ASSERT_VALUES_EQUAL(report["full_writes"].GetUInteger() + report["partial_writes"].GetUInteger()
            + report["DELETE"].GetUInteger() + report["DELETE ON"].GetUInteger(), report["dml"].GetUInteger());
        const auto described = session.DescribeTable(path).ExtractValueSync();
        UNIT_ASSERT_C(described.IsSuccess(), described.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(described.GetTableDescription().GetIndexDescriptions().size(), 3);
        CreateChecker(driver)->Run(path, IChecker::EIndexScope::Synchronous);
    }

    Y_UNIT_TEST(MultiShardTableOneIndex) {
        UNIT_ASSERT_NO_EXCEPTION(RunTest(10, 1000, 1, TRunSettings {
            .PkOverlap = true,
            .IndexOverlap = false,
            .WithDataColumn = false,
            .UniqIndex = false
        }));
    }

    Y_UNIT_TEST(MultiShardTableOneUniqIndex) {
        UNIT_ASSERT_NO_EXCEPTION(RunTest(10, 2000, 1, TRunSettings {
            .PkOverlap = true,
            .IndexOverlap = false,
            .WithDataColumn = false,
            .UniqIndex = true
        }));
    }

    Y_UNIT_TEST(MultiShardTableUniqAndNonUniqIndex) {
        UNIT_ASSERT_NO_EXCEPTION(RunTest(10, 2000, 2, TRunSettings {
            .PkOverlap = true,
            .IndexOverlap = false,
            .WithDataColumn = false,
            .UniqIndex = true
        }));
    }

    Y_UNIT_TEST(MultiShardTableOneIndexDataColumn) {
        UNIT_ASSERT_NO_EXCEPTION(RunTest(10, 1000, 1, TRunSettings{
            .PkOverlap = true,
            .IndexOverlap = false,
            .WithDataColumn = true,
            .UniqIndex = false
        }));
    }

    Y_UNIT_TEST(MultiShardTableOneUniqIndexDataColumn) {
        UNIT_ASSERT_NO_EXCEPTION(RunTest(10, 2000, 1, TRunSettings {
            .PkOverlap = true,
            .IndexOverlap = false,
            .WithDataColumn = true,
            .UniqIndex = true
        }));
    }

    Y_UNIT_TEST(MultiShardTableOneIndexIndexOverlap) {
        UNIT_ASSERT_NO_EXCEPTION(RunTest(10, 1000, 1, TRunSettings{
            .PkOverlap = false,
            .IndexOverlap = true,
            .WithDataColumn = false,
            .UniqIndex = false
        }));
    }

    Y_UNIT_TEST(MultiShardTableOneIndexIndexOverlapDataColumn) {
        UNIT_ASSERT_NO_EXCEPTION(RunTest(10, 1000, 1, TRunSettings{
            .PkOverlap = false,
            .IndexOverlap = true,
            .WithDataColumn = true,
            .UniqIndex = false
        }));
    }

    Y_UNIT_TEST(MultiShardTableOneIndexPkOverlap) {
        UNIT_ASSERT_NO_EXCEPTION(RunTest(10, 1000, 1, TRunSettings{
            .PkOverlap = true,
            .IndexOverlap = false,
            .WithDataColumn = false,
            .UniqIndex = false
        }));
    }

    Y_UNIT_TEST(MultiShardTableTwoIndexes) {
        UNIT_ASSERT_NO_EXCEPTION(RunTest(10, 1000, 2, TRunSettings{
            .PkOverlap = false,
            .IndexOverlap = false,
            .WithDataColumn = false,
            .UniqIndex = false
        }));
    }

    void RunOnlineBuildTest(bool withDataColumn) {
        TKikimrRunner kikimr;

        auto driver = NYdb::TDriver(
            TDriverConfig()
                .SetEndpoint(kikimr.GetEndpoint()));

        auto uploader = CreateUploader(driver, TABLE_PATH, TUploaderParams{1});

        static const TString keyColumnName = "key";
        auto builder = TTableBuilder()
            .AddNullableColumn(keyColumnName, EPrimitiveType::Uint64)
            .AddNullableColumn("value", EPrimitiveType::Utf8)
            .AddSecondaryIndex("value", "value")
            .SetPrimaryKeyColumns({keyColumnName});

        if (withDataColumn) {
            builder.AddNullableColumn("payload", EPrimitiveType::Double);
        }

        try {
            uploader->Run(CreateDataProvider(5000, 1, builder.Build()));

            auto workLoader = CreateWorkLoader(driver);
            ui32 stms =
                IWorkLoader::LC_UPSERT |
                (withDataColumn ? IWorkLoader::LC_ALTER_ADD_INDEX_WITH_DATA_COLUMN : IWorkLoader::LC_ALTER_ADD_INDEX);
            workLoader->Run(TABLE_PATH, stms, IWorkLoader::TRunSettings{2000, 1, 1});
            auto checker = CreateChecker(driver);
            checker->Run(TABLE_PATH);
            driver.Stop(true);
        } catch (const std::exception& ex) {
            Cerr << ex.what() << Endl;
            Y_ABORT("test failed with exception");
        }
    }

    Y_UNIT_TEST(OnlineBuild) {
        RunOnlineBuildTest(false);
    }

    Y_UNIT_TEST(OnlineBuildWithDataColumn) {
        RunOnlineBuildTest(true);
    }
}
