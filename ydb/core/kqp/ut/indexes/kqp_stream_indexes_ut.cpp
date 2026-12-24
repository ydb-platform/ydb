#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/testlib/common_helper.h>
#include <ydb/core/tx/datashard/datashard.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <util/generic/algorithm.h>
#include <util/generic/scope.h>
#include <util/string/join.h>


namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NQuery;

Y_UNIT_TEST_SUITE(KqpStreamIndexes) {
    void RunTest(TString query,
                TString mainResult,
                TString indexResult,
                bool exists,
                bool indexOverlap,
                bool pkOverlap = false,
                bool cover = false,
                bool indexDefault = false) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        const TString createQuery = Sprintf(R"(
            CREATE TABLE `/Root/DataShard` (
                Col1 Uint64,
                Col2 Uint64 %s,
                Col3 Uint64,
                INDEX idx GLOBAL ON (Col2 %s) %s,
                PRIMARY KEY (Col1 %s)
            );
        )",
        indexDefault ? "DEFAULT 42" : "",
        indexOverlap ? ", Col1" : "",
        cover ? "COVER (Col3)" : "",
        pkOverlap ? ", Col2" : "");

        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        if (exists) {
            auto it = client.ExecuteQuery(
                "INSERT INTO `/Root/DataShard` (Col1, Col2, Col3) VALUES (0u, 1u, 1u);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx(),
                TExecuteQuerySettings().ClientTimeout(TDuration::MilliSeconds(1000))).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        {
            auto it = client.ExecuteQuery(
                query,
                NYdb::NQuery::TTxControl::BeginTx().CommitTx(),
                TExecuteQuerySettings().ClientTimeout(TDuration::MilliSeconds(1000))).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT Col1, Col2, Col3 FROM `/Root/DataShard`;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx(), TExecuteQuerySettings().ClientTimeout(TDuration::MilliSeconds(1000))).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, mainResult);
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT * FROM `/Root/DataShard/idx/indexImplTable`;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx(), TExecuteQuerySettings().ClientTimeout(TDuration::MilliSeconds(1000))).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, indexResult);
        }
    }

    Y_UNIT_TEST_TWIN(InsertFull, overlap) {
        RunTest(
            "INSERT INTO `/Root/DataShard` (Col1, Col2, Col3) VALUES (0u, 0u, 0u);",
            R"([[[0u];[0u];[0u]]])",
            R"([[[0u];[0u]]])",
            false,
            overlap);
    }

    Y_UNIT_TEST_QUAD(ReplaceFull, exists, overlap) {
        RunTest(
            "REPLACE INTO `/Root/DataShard` (Col1, Col2, Col3) VALUES (0u, 0u, 0u);",
            R"([[[0u];[0u];[0u]]])",
            R"([[[0u];[0u]]])",
            exists,
            overlap);
    }

    Y_UNIT_TEST_QUAD(UpsertFull, exists, overlap) {
        RunTest(
            "UPSERT INTO `/Root/DataShard` (Col1, Col2, Col3) VALUES (0u, 0u, 0u);",
            R"([[[0u];[0u];[0u]]])",
            R"([[[0u];[0u]]])",
            exists,
            overlap);
    }

    Y_UNIT_TEST_TWIN(InsertNoColumn, overlap) {
        RunTest(
            "INSERT INTO `/Root/DataShard` (Col1, Col3) VALUES (0u, 0u);",
            R"([[[0u];#;[0u]]])",
            R"([[[0u];#]])",
            false,
            overlap);
    }

    Y_UNIT_TEST_TWIN(InsertDefaultColumn, overlap) {
        RunTest(
            "INSERT INTO `/Root/DataShard` (Col1, Col3) VALUES (0u, 0u);",
            R"([[[0u];[42u];[0u]]])",
            R"([[[0u];[42u]]])",
            false,
            overlap,
            false,
            false,
            true);
    }

    Y_UNIT_TEST_TWIN(InsertNoColumn2, overlap) {
        RunTest(
            "INSERT INTO `/Root/DataShard` (Col1, Col2) VALUES (0u, 0u);",
            R"([[[0u];[0u];#]])",
            R"([[[0u];[0u]]])",
            false,
            overlap);
    }

    Y_UNIT_TEST_QUAD(ReplaceNoColumn, exists, overlap) {
        RunTest(
            "REPLACE INTO `/Root/DataShard` (Col1, Col3) VALUES (0u, 0u);",
            R"([[[0u];#;[0u]]])",
            R"([[[0u];#]])",
            exists,
            overlap);
    }

    Y_UNIT_TEST_QUAD(ReplaceNoColumn2, exists, overlap) {
        RunTest(
            "REPLACE INTO `/Root/DataShard` (Col1, Col2) VALUES (0u, 0u);",
            R"([[[0u];[0u];#]])",
            R"([[[0u];[0u]]])",
            exists,
            overlap);
    }

    Y_UNIT_TEST_TWIN(UpsertNoColumnNotExists, overlap) {
        RunTest(
            "UPSERT INTO `/Root/DataShard` (Col1, Col3) VALUES (0u, 0u);",
            R"([[[0u];#;[0u]]])",
            R"([[[0u];#]])",
            false,
            overlap);
    }

    Y_UNIT_TEST_TWIN(UpsertNoColumnExists, overlap) {
        RunTest(
            "UPSERT INTO `/Root/DataShard` (Col1, Col3) VALUES (0u, 0u);",
            R"([[[0u];[1u];[0u]]])",
            R"([[[0u];[1u]]])",
            true,
            overlap);
    }

    Y_UNIT_TEST_TWIN(UpsertDefaultColumnNotExists, overlap) {
        RunTest(
            "UPSERT INTO `/Root/DataShard` (Col1, Col3) VALUES (0u, 0u);",
            R"([[[0u];[42u];[0u]]])",
            R"([[[0u];[42u]]])",
            false,
            overlap,
            false,
            false,
            true);
    }

    Y_UNIT_TEST_TWIN(UpsertDefaultColumnExists, overlap) {
        RunTest(
            "UPSERT INTO `/Root/DataShard` (Col1, Col3) VALUES (0u, 0u);",
            R"([[[0u];[1u];[0u]]])",
            R"([[[0u];[1u]]])",
            true,
            overlap,
            false,
            false,
            true);
    }

    Y_UNIT_TEST_TWIN(UpsertDefaultColumnNotExists2, overlap) {
        RunTest(
            "UPSERT INTO `/Root/DataShard` (Col1, Col2) VALUES (0u, 0u);",
            R"([[[0u];[0u];#]])",
            R"([[[0u];[0u]]])",
            false,
            overlap,
            false,
            false,
            true);
    }

    Y_UNIT_TEST_TWIN(UpsertDefaultColumnExists2, overlap) {
        RunTest(
            "UPSERT INTO `/Root/DataShard` (Col1, Col2) VALUES (0u, 0u);",
            R"([[[0u];[0u];[1u]]])",
            R"([[[0u];[0u]]])",
            true,
            overlap,
            false,
            false,
            true);
    }

    Y_UNIT_TEST_TWIN(UpsertNoColumnNotExists2, overlap) {
        RunTest(
            "UPSERT INTO `/Root/DataShard` (Col1, Col2) VALUES (0u, 0u);",
            R"([[[0u];[0u];#]])",
            R"([[[0u];[0u]]])",
            false,
            overlap);
    }

    Y_UNIT_TEST_TWIN(UpsertNoColumnExists2, overlap) {
        RunTest(
            "UPSERT INTO `/Root/DataShard` (Col1, Col2) VALUES (0u, 0u);",
            R"([[[0u];[0u];[1u]]])",
            R"([[[0u];[0u]]])",
            true,
            overlap);
    }

    Y_UNIT_TEST_QUAD(DeleteKey, exists, overlap) {
        RunTest(
            "DELETE FROM `/Root/DataShard` WHERE Col1 = 0u;",
            R"([])",
            R"([])",
            exists,
            overlap);
    }

    Y_UNIT_TEST_QUAD(DeleteKey2, exists, overlap) {
        RunTest(
            "DELETE FROM `/Root/DataShard` ON SELECT 0u AS Col1;",
            R"([])",
            R"([])",
            exists,
            overlap);
    }

    Y_UNIT_TEST_TWIN(UpdateKeyExists, overlap) {
        RunTest(
            "UPDATE `/Root/DataShard` SET Col2 = 0u WHERE Col1 = 0u;",
            R"([[[0u];[0u];[1u]]])",
            R"([[[0u];[0u]]])",
            true,
            overlap);
    }

    Y_UNIT_TEST_TWIN(UpdateKeyNotExists, overlap) {
        RunTest(
            "UPDATE `/Root/DataShard` SET Col2 = 0u WHERE Col1 = 0u;",
            R"([])",
            R"([])",
            false,
            overlap);
    }

    Y_UNIT_TEST_TWIN(UpdateKeyExists2, overlap) {
        RunTest(
            "UPDATE `/Root/DataShard` SET Col3 = 0u WHERE Col1 = 0u;",
            R"([[[0u];[1u];[0u]]])",
            R"([[[0u];[1u]]])",
            true,
            overlap);
    }

    Y_UNIT_TEST_TWIN(UpdateKeyNotExists2, overlap) {
        RunTest(
            "UPDATE `/Root/DataShard` SET Col3 = 0u WHERE Col1 = 0u;",
            R"([])",
            R"([])",
            false,
            overlap);
    }

    Y_UNIT_TEST_TWIN(UpdateKeyExists3, overlap) {
        RunTest(
            "UPDATE `/Root/DataShard` ON SELECT 0u AS Col1, 0u AS Col3;",
            R"([[[0u];[1u];[0u]]])",
            R"([[[0u];[1u]]])",
            true,
            overlap);
    }

    Y_UNIT_TEST_TWIN(UpdateKeyNotExists3, overlap) {
        RunTest(
            "UPDATE `/Root/DataShard` ON SELECT 0u AS Col1, 0u AS Col3;",
            R"([])",
            R"([])",
            false,
            overlap);
    }

    Y_UNIT_TEST_TWIN(UpdateKeyExists4, overlap) {
        RunTest(
            "UPDATE `/Root/DataShard` ON SELECT 0u AS Col1, 0u AS Col2;",
            R"([[[0u];[0u];[1u]]])",
            R"([[[0u];[0u]]])",
            true,
            overlap);
    }

    Y_UNIT_TEST_TWIN(UpdateKeyNotExists4, overlap) {
        RunTest(
            "UPDATE `/Root/DataShard` ON SELECT 0u AS Col1, 0u AS Col2;",
            R"([])",
            R"([])",
            false,
            overlap);
    }

    Y_UNIT_TEST_TWIN(TestUpdateOn, overlap) {
        RunTest(
            "UPDATE `/Root/DataShard` ON SELECT 0u AS Col1, 1u AS Col2, 0u AS Col3;",
            R"([[[0u];[1u];[0u]]])",
            R"([[[0u];[1u]]])",
            true,
            false,
            overlap,
            false);
    }

    Y_UNIT_TEST_TWIN(TestUpdateOnCover, overlap) {
        RunTest(
            "UPDATE `/Root/DataShard` ON SELECT 0u AS Col1, 1u AS Col2, 0u AS Col3;",
            R"([[[0u];[1u];[0u]]])",
            R"([[[0u];[1u];[0u]]])",
            true,
            false,
            overlap,
            true);
    }

    Y_UNIT_TEST(SecondaryIsPrimaryPrefix) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        const TString createQuery = Sprintf(R"(
            CREATE TABLE `/Root/DataShard` (
                c0 Int64, c1 Int32, c2 Utf8, c3 Bool, c4 Int8, c5 Uint64, c6 Uint8, c7 Int32,
                PRIMARY KEY (c0, c1),
                INDEX idx0 GLOBAL UNIQUE SYNC ON (c0),
                INDEX idx1 GLOBAL SYNC ON (c3),
            );
        )");

        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto it = client.ExecuteQuery(
                R"(INSERT INTO `/Root/DataShard` (c0, c1, c2, c3, c4) VALUES (0, 0, "test", true, 0);)",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx(),
                TExecuteQuerySettings().ClientTimeout(TDuration::MilliSeconds(1000))).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        {
            auto it = client.ExecuteQuery(
                R"(UPSERT INTO `/Root/DataShard` (c0, c1, c2, c3, c4) VALUES (0, 1, "test", true, 0);)",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx(),
                TExecuteQuerySettings().ClientTimeout(TDuration::MilliSeconds(1000))).ExtractValueSync();
            UNIT_ASSERT_C(it.GetStatus() == NYdb::EStatus::PRECONDITION_FAILED, it.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT c0, c1 FROM `/Root/DataShard` ORDER BY c0, c1;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx(), TExecuteQuerySettings().ClientTimeout(TDuration::MilliSeconds(1000))).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[[0];[0]]])");
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT c0, c1 FROM `/Root/DataShard/idx0/indexImplTable` ORDER BY c0, c1;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx(), TExecuteQuerySettings().ClientTimeout(TDuration::MilliSeconds(1000))).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[[0];[0]]])");
        }
    }

    Y_UNIT_TEST(SecondaryNullDelete) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        const TString createQuery = Sprintf(R"(
            CREATE TABLE `/Root/DataShard` (
                c0 Bool, c1 Uint32, c2 Bool,
                PRIMARY KEY (c0),
                INDEX idx0 GLOBAL SYNC ON (c2) COVER (c1),
            );
        )");

        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto it = client.ExecuteQuery(
                R"(
                    INSERT INTO `/Root/DataShard` (c0, c1, c2) VALUES
                    (true, 0, true),
                    (false, 0, false),
                    (NULL, 0, true);
                )",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx(),
                TExecuteQuerySettings().ClientTimeout(TDuration::MilliSeconds(1000))).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        {
            auto it = client.ExecuteQuery(
                R"(
                    DELETE FROM `/Root/DataShard` ON (c0) VALUES (true), (false);
                    INSERT INTO `/Root/DataShard` (c0, c1, c2) VALUES (false, 0, false);
                )",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx(),
                TExecuteQuerySettings().ClientTimeout(TDuration::MilliSeconds(1000))).ExtractValueSync();
            UNIT_ASSERT_C(it.GetStatus() == NYdb::EStatus::SUCCESS, it.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                $main = SELECT COUNT(*) FROM `/Root/DataShard`;
                $index = SELECT COUNT(*) FROM `/Root/DataShard/idx0/indexImplTable`;
                SELECT $main, $index;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx(), TExecuteQuerySettings().ClientTimeout(TDuration::MilliSeconds(1000))).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[[2u];[2u]]])");
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT c0, c1, c2 FROM `/Root/DataShard` ORDER BY c0, c1;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx(), TExecuteQuerySettings().ClientTimeout(TDuration::MilliSeconds(1000))).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[#;[0u];[%true]];[[%false];[0u];[%false]]])");
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT c0, c1, c2 FROM `/Root/DataShard/idx0/indexImplTable` ORDER BY c0, c1;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx(), TExecuteQuerySettings().ClientTimeout(TDuration::MilliSeconds(1000))).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[#;[0u];[%true]];[[%false];[0u];[%false]]])");
        }
    }

    Y_UNIT_TEST(SecondaryUniqueCheckTwoRows) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        const TString createQuery = Sprintf(R"(
            CREATE TABLE `/Root/DataShard` (
                c0 Bool, c1 Int64, c2 Bool,
                PRIMARY KEY (c0),
                INDEX idx0 GLOBAL UNIQUE SYNC ON (c2),
            );
        )");

        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto it = client.ExecuteQuery(
                R"(
                    INSERT INTO `/Root/DataShard` (c0, c1, c2) VALUES
                        (false, 0, true),
                        (NULL, NULL, false);
                )",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }


        {
            auto it = client.ExecuteQuery(
                R"(
                    UPSERT INTO `/Root/DataShard` (c0, c1, c2) VALUES
                        (false, 2817, false),
                        (true, 60403, true);
                )",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::PRECONDITION_FAILED, it.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT c0, c1, c2 FROM `/Root/DataShard` ORDER BY c0, c1, c2;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[#;#;[%false]];[[%false];[0];[%true]]])");
        }
    }

    Y_UNIT_TEST_TWIN(SecondaryAndReturning, WithIndex) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        const TString createQuery = Sprintf(R"(
            CREATE TABLE `/Root/DataShard` (
                c0 Int64, c1 Int64, c2 Int64,
                PRIMARY KEY (c0),
                %s
            );
        )", WithIndex ? "INDEX idx0 GLOBAL SYNC ON (c2)," : "");

        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto it = client.StreamExecuteQuery(
                R"(
                    INSERT INTO `/Root/DataShard` (c0, c1, c2) VALUES
                        (0, 1, 2)
                    RETURNING c0, c1, c2;
                )",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[[0];[1];[2]]])");
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT c0, c1, c2 FROM `/Root/DataShard` ORDER BY c0, c1, c2;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[[0];[1];[2]]])");
        }

        {
            auto it = client.StreamExecuteQuery(
                R"(
                    UPSERT INTO `/Root/DataShard` (c0, c1, c2) VALUES
                        (0, 10, 20)
                    RETURNING c0, c1, c2;
                )",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[[0];[10];[20]]])");
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT c0, c1, c2 FROM `/Root/DataShard` ORDER BY c0, c1, c2;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[[0];[10];[20]]])");
        }

        {
            auto it = client.StreamExecuteQuery(
                R"(
                    UPDATE `/Root/DataShard`
                    SET c2 = c2 + 10
                    WHERE c0 = 0
                    RETURNING c0, c1, c2;
                )",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[[0];[10];[30]]])");
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT c0, c1, c2 FROM `/Root/DataShard` ORDER BY c0, c1, c2;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[[0];[10];[30]]])");
        }

        {
            auto it = client.StreamExecuteQuery(
                R"(
                    DELETE FROM `/Root/DataShard` ON (c0) VALUES (0)
                    RETURNING c0, c1, c2;
                )",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[[0];[10];[30]]])");
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT c0, c1, c2 FROM `/Root/DataShard` ORDER BY c0, c1, c2;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([])");
        }
    }

    Y_UNIT_TEST_TWIN(SecondaryAndReturningInteractive, WithIndex) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        const TString createQuery = Sprintf(R"(
            CREATE TABLE `/Root/DataShard` (
                c0 Int64, c1 Int64, c2 Int64,
                PRIMARY KEY (c0),
                %s
            );
        )", WithIndex ? "INDEX idx0 GLOBAL SYNC ON (c2)," : "");

        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto session = client.GetSession().GetValueSync().GetSession();

            auto it = session.ExecuteQuery(
                R"(
                    INSERT INTO `/Root/DataShard` (c0, c1, c2) VALUES
                        (0, 1, 2)
                    RETURNING c0, c1, c2;
                )",
                NYdb::NQuery::TTxControl::BeginTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString output = FormatResultSetYson(it.GetResultSet(0));
            CompareYson(output, R"([[[0];[1];[2]]])");

            auto tx = it.GetTransaction();
            UNIT_ASSERT(tx);
            UNIT_ASSERT(tx->IsActive());

            auto commitResult = tx->Commit().ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::SUCCESS, commitResult.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT c0, c1, c2 FROM `/Root/DataShard` ORDER BY c0, c1, c2;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[[0];[1];[2]]])");
        }
    }

    Y_UNIT_TEST(TpccPaymentReturning) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        const TString createQuery = Sprintf(R"(
            CREATE TABLE `/Root/warehouse` (
                W_ID       Int32          NOT NULL,
                W_YTD      Double,
                W_TAX      Double,
                W_NAME     Utf8,
                W_STREET_1 Utf8,
                W_STREET_2 Utf8,
                W_CITY     Utf8,
                W_STATE    Utf8,
                W_ZIP      Utf8,

                PRIMARY KEY (W_ID)
            );

            CREATE TABLE `/Root/district` (
                D_W_ID      Int32            NOT NULL,
                D_ID        Int32            NOT NULL,
                D_YTD       Double,
                D_TAX       Double,
                D_NEXT_O_ID Int32,
                D_NAME      Utf8,
                D_STREET_1  Utf8,
                D_STREET_2  Utf8,
                D_CITY      Utf8,
                D_STATE     Utf8,
                D_ZIP       Utf8,

                PRIMARY KEY (D_W_ID, D_ID)
            );
        )");

        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto session = client.GetSession().GetValueSync().GetSession();
            auto it = session.ExecuteQuery(
                R"(
                    INSERT INTO `/Root/warehouse` (W_ID, W_YTD, W_TAX, W_NAME, W_STREET_1, W_STREET_2, W_CITY, W_STATE, W_ZIP) VALUES
                        (1, 1.1, 1.2, "name", "street1", "street2", "city", "state", "zip");
                    INSERT INTO `/Root/district` (D_W_ID, D_ID, D_YTD, D_TAX, D_NEXT_O_ID, D_NAME, D_STREET_1, D_STREET_2, D_CITY, D_STATE, D_ZIP) VALUES
                        (1, 1, 1.1, 1.2, 1, "name", "street1", "street2", "city", "state", "zip");
                )",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        {
            auto session = client.GetSession().GetValueSync().GetSession();

            auto params = TParamsBuilder()
                .AddParam("$w_id").Int32(1).Build()
                .AddParam("$payment").Double(100.1).Build()
                .Build();

            auto it = session.ExecuteQuery(
                R"(
                    DECLARE $w_id AS Int32;
                    DECLARE $payment AS Double;

                    UPDATE `/Root/warehouse`
                    SET W_YTD = W_YTD + $payment
                    WHERE W_ID = $w_id
                    RETURNING W_STREET_1, W_STREET_2, W_CITY, W_STATE, W_ZIP, W_NAME;
                )",
                NYdb::NQuery::TTxControl::BeginTx(), std::move(params)).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString output = FormatResultSetYson(it.GetResultSet(0));
            CompareYson(output, R"([[["street1"];["street2"];["city"];["state"];["zip"];["name"]]])");

            auto tx = it.GetTransaction();
            UNIT_ASSERT(tx);
            UNIT_ASSERT(tx->IsActive());

            {
                auto params = TParamsBuilder()
                    .AddParam("$d_w_id").Int32(1).Build()
                    .AddParam("$d_id").Int32(1).Build()
                    .AddParam("$payment").Double(100.1).Build()
                    .Build();

                auto it = session.ExecuteQuery(
                R"(
                    DECLARE $d_w_id AS Int32;
                    DECLARE $d_id AS Int32;
                    DECLARE $payment AS Double;

                    UPDATE `/Root/district`
                    SET D_YTD = D_YTD + $payment
                    WHERE D_W_ID = $d_w_id
                    AND D_ID = $d_id
                    RETURNING D_STREET_1, D_STREET_2, D_CITY, D_STATE, D_ZIP, D_NAME;
                )",
                NYdb::NQuery::TTxControl::Tx(*tx), std::move(params)).ExtractValueSync();
                UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
                TString output = FormatResultSetYson(it.GetResultSet(0));
                CompareYson(output, R"([[["street1"];["street2"];["city"];["state"];["zip"];["name"]]])");
            }

            auto commitResult = tx->Commit().ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(commitResult.GetStatus(), EStatus::SUCCESS, commitResult.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(R"(
                SELECT W_ID, W_YTD FROM `/Root/warehouse`;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[1;[101.2]]])");
        }
    }

    Y_UNIT_TEST_TWIN(UpdateDeleteReturningOnlyKey, StreamIndex) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamIndex);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        const TString createQuery = Sprintf(R"(
            CREATE TABLE `/Root/DataShard` (
                c0 Int64, c1 Int64, c2 Int64,
                PRIMARY KEY (c0, c1),
                INDEX idx0 GLOBAL SYNC ON (c1)
            );
        )");

        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        auto it = client.ExecuteQuery(
            R"(
                INSERT INTO `/Root/DataShard` (c0, c1, c2) VALUES (0, 0, 0);
            )",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

        {
            auto it = client.StreamExecuteQuery(
                R"(
                    UPDATE `/Root/DataShard` ON (c0, c1, c2) VALUES (0, 0, 1)
                    RETURNING c1;
                )",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[[0]]])");
        }

        {
            auto it = client.StreamExecuteQuery(
                R"(
                    DELETE FROM `/Root/DataShard` ON (c0, c1) VALUES (0, 0)
                    RETURNING c1;
                )",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            TString output = StreamResultToYson(it);
            CompareYson(output, R"([[[0]]])");
        }
    }

    Y_UNIT_TEST_TWIN(ManyEmptyReturningClauses, StreamIndex) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamIndex);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        const TString createQuery = R"(
            CREATE TABLE `/Root/DataShard` (
                c1 Bool, c2 Utf8 NOT NULL, c3 Int8 NOT NULL, c4 Uint32 NOT NULL, c5 Int8, c6 Uint8 NOT NULL,
                PRIMARY KEY (c5),
            );
        )";

        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto params = TParamsBuilder()
                .AddParam("$p0_rows")
                    .BeginList()
                    .AddListItem()
                        .BeginStruct()
                        .AddMember("c5").Int8(0)
                        .EndStruct()
                    .EndList()
                    .Build()
                .AddParam("$p1_rows")
                    .BeginList()
                    .AddListItem()
                        .BeginStruct()
                        .AddMember("c5").Int8(1)
                        .EndStruct()
                    .EndList()
                    .Build()
                .Build();

            auto it = client.ExecuteQuery(
                R"(
                    DELETE FROM `/Root/DataShard` ON
                    SELECT * FROM AS_TABLE($p0_rows)
                    RETURNING c6, c1, c2, c5, c4, c3;

                    DELETE FROM `/Root/DataShard` ON
                    SELECT * FROM AS_TABLE($p1_rows)
                    RETURNING c5;
                )",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx(), params).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(SecondaryIndexInsertDuplicates, StreamIndex) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamIndex);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        const TString createQuery = Sprintf(R"(
            CREATE TABLE `/Root/DataShard` (
                c0 Bool, c1 Int64,
                PRIMARY KEY (c0),
                INDEX idx0 GLOBAL SYNC ON (c1),
            );
        )");

        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            NYdb::NQuery::TExecuteQuerySettings execSettings;
            execSettings.StatsMode(NYdb::NQuery::EStatsMode::Basic);
            auto it = client.ExecuteQuery(
                R"(
                    INSERT INTO `/Root/DataShard` (c0, c1) VALUES
                        (false, 0),
                        (false, 1);
                )",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx(), execSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(it.GetStatus(), EStatus::PRECONDITION_FAILED);

            auto stats = NYdb::TProtoAccessor::GetProto(*it.GetStats());
            Cerr << stats.DebugString() << Endl;

            if (StreamIndex) {
                UNIT_ASSERT_VALUES_EQUAL(stats.query_phases_size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).affected_shards(), 0);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(stats.query_phases_size(), 3);
                UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).affected_shards(), 0);
                UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(1).affected_shards(), 1);
                UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(2).affected_shards(), 0);
            }
        }

    }

    Y_UNIT_TEST_TWIN(UpsertUniqIndexNullKeys, StreamIndex) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamIndex);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                u Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL UNIQUE SYNC ON (u)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto it = client.ExecuteQuery(R"(
                UPSERT INTO `/Root/T` (pk, u) VALUES
                    (1, NULL),
                    (2, NULL),
                    (3, 100),
                    (4, NULL);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];#];[[2];#];[[3];[100]];[[4];#]])", StreamResultToYson(it));
        }

        {
            auto it = client.ExecuteQuery(
                "UPSERT INTO `/Root/T` (pk, u) VALUES (5, NULL);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];#];[[2];#];[[3];[100]];[[4];#];[[5];#]])", StreamResultToYson(it));
        }

        {
            auto it = client.ExecuteQuery(
                "UPSERT INTO `/Root/T` (pk, u) VALUES (6, 100);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::PRECONDITION_FAILED, it.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(UpsertUniqIndexCompositePartialNull, StreamIndex) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamIndex);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                a Int64,
                b Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL UNIQUE SYNC ON (a, b)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto it = client.ExecuteQuery(R"(
                UPSERT INTO `/Root/T` (pk, a, b) VALUES
                    (1, 1, NULL),
                    (2, 1, NULL),
                    (3, NULL, 1),
                    (4, NULL, 1),
                    (5, 7, 8);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(
                R"([[[1];#;[1]];[[1];#;[2]];[#;[1];[3]];[#;[1];[4]];[[7];[8];[5]]])",
                StreamResultToYson(it));
        }

        {
            auto it = client.ExecuteQuery(
                "UPSERT INTO `/Root/T` (pk, a, b) VALUES (6, 7, 8);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::PRECONDITION_FAILED, it.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(InsertUniqIndexConflictMessages, StreamIndex) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamIndex);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                u Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL UNIQUE SYNC ON (u)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto it = client.ExecuteQuery(
                "INSERT INTO `/Root/T` (pk, u) VALUES (1, 100);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        {
            auto it = client.ExecuteQuery(
                "INSERT INTO `/Root/T` (pk, u) VALUES (2, 100);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::PRECONDITION_FAILED, it.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(it.GetIssues().ToString(), "Conflict with existing key.");
        }

        {
            auto it = client.ExecuteQuery(R"(
                INSERT INTO `/Root/T` (pk, u) VALUES
                    (3, 200),
                    (4, 200);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::PRECONDITION_FAILED, it.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(it.GetIssues().ToString(), "Duplicated keys found.");
        }

        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[100]]])", StreamResultToYson(it));
        }
    }

    Y_UNIT_TEST_TWIN(UpsertUniqIndexInternalConflictIsAtomic, StreamIndex) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamIndex);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto result = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                u Int64,
                payload Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL UNIQUE SYNC ON (u)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();
        {
            auto it = client.ExecuteQuery(R"(
                UPSERT INTO `/Root/T` (pk, u, payload) VALUES
                    (1, 100, 10),
                    (2, 200, 20);
            )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        // The first row updates an existing primary key, while the second row is new.
        // Their duplicate unique key must reject the whole statement, including the update.
        {
            auto it = client.ExecuteQuery(R"(
                UPSERT INTO `/Root/T` (pk, u, payload) VALUES
                    (1, 300, 11),
                    (3, 300, 30);
            )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::PRECONDITION_FAILED, it.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(it.GetIssues().ToString(), "Duplicated keys found.");
        }

        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[10];[1];[100]];[[20];[2];[200]]])", StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY u;",
                TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[100]];[[2];[200]]])", StreamResultToYson(it));
        }
    }

    Y_UNIT_TEST_TWIN(UpdateUniqIndexConflictIsAtomic, StreamIndex) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamIndex);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto result = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                u Int64,
                payload Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL UNIQUE SYNC ON (u)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();
        {
            auto it = client.ExecuteQuery(R"(
                UPSERT INTO `/Root/T` (pk, u, payload) VALUES
                    (1, 100, 10),
                    (2, 200, 20),
                    (3, 300, 30);
            )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        // Both selected rows would acquire the same unique key. No selected row may
        // be updated when validation rejects the statement.
        {
            auto it = client.ExecuteQuery(R"(
                UPDATE `/Root/T` SET u = 400, payload = payload + 1 WHERE pk <= 2;
            )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::PRECONDITION_FAILED, it.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[10];[1];[100]];[[20];[2];[200]];[[30];[3];[300]]])", StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY u;",
                TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[100]];[[2];[200]];[[3];[300]]])", StreamResultToYson(it));
        }
    }

    void RunUpdateUniqIndexSwap(bool streamIndex, bool expectSuccess) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(streamIndex);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto result = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                u Int64,
                payload Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL UNIQUE SYNC ON (u)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();
        {
            auto it = client.ExecuteQuery(R"(
                UPSERT INTO `/Root/T` (pk, u, payload) VALUES
                    (1, 100, 10),
                    (2, 200, 20),
                    (3, 300, 30);
            )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        // Regardless of whether this write path supports a key swap, it must not
        // expose a partially swapped state.
        {
            auto it = client.ExecuteQuery(R"(
                UPDATE `/Root/T`
                SET u = CASE WHEN pk = 1 THEN 200 ELSE 100 END,
                    payload = payload + 1
                WHERE pk <= 2;
            )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            if (expectSuccess) {
                UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::PRECONDITION_FAILED, it.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS(it.GetIssues().ToString(), "Conflict with existing key.");
            }
        }

        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(
                expectSuccess
                    ? R"([[[11];[1];[200]];[[21];[2];[100]];[[30];[3];[300]]])"
                    : R"([[[10];[1];[100]];[[20];[2];[200]];[[30];[3];[300]]])",
                StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY u;",
                TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(
                expectSuccess
                    ? R"([[[2];[100]];[[1];[200]];[[3];[300]]])"
                    : R"([[[1];[100]];[[2];[200]];[[3];[300]]])",
                StreamResultToYson(it));
        }
    }

    Y_UNIT_TEST(UpdateUniqIndexSwapLegacyWriteSucceeds) {
        RunUpdateUniqIndexSwap(false, true);
    }

    Y_UNIT_TEST(UpdateUniqIndexSwapStreamWriteRollsBack) {
        RunUpdateUniqIndexSwap(true, false);
    }

    Y_UNIT_TEST_QUAD(InsertConflictMessages, WithIndex, StreamIndex) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamIndex);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = WithIndex
            ? R"(
                CREATE TABLE `/Root/T` (
                    pk Int64,
                    u Int64,
                    v Int64,
                    PRIMARY KEY (pk),
                    INDEX idx GLOBAL SYNC ON (u)
                );
            )"
            : R"(
                CREATE TABLE `/Root/T` (
                    pk Int64,
                    u Int64,
                    v Int64,
                    PRIMARY KEY (pk)
                );
            )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto it = client.ExecuteQuery(
                "INSERT INTO `/Root/T` (pk, u, v) VALUES (1, 100, 10);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        {
            auto it = client.ExecuteQuery(
                "INSERT INTO `/Root/T` (pk, u, v) VALUES (1, 200, 20);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::PRECONDITION_FAILED, it.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(it.GetIssues().ToString(), "Conflict with existing key.", it.GetIssues().ToString());
        }

        {
            auto it = client.ExecuteQuery(R"(
                INSERT INTO `/Root/T` (pk, u, v) VALUES
                    (2, 300, 30),
                    (2, 400, 40);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::PRECONDITION_FAILED, it.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(
                it.GetIssues().ToString(),
                WithIndex ? "Duplicated keys found." : "Conflict with existing key.",
                it.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[100];[10]]])", StreamResultToYson(it));
        }
    }

    Y_UNIT_TEST_TWIN(InsertAbortConflictWithUserEnsure, StreamIndex) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamIndex);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/table1` (
                col1 Int64,
                col2 Utf8,
                PRIMARY KEY (col1),
                INDEX idx1 GLOBAL SYNC ON (col2)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto it = client.ExecuteQuery(
                "INSERT INTO `/Root/table1` (col1, col2) VALUES (1, 'a');",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        {
            auto it = client.ExecuteQuery(R"(
                $exists = SELECT COUNT(*) FROM `/Root/table1` WHERE col1 = 1;
                SELECT Ensure(0, $exists == 0, "Object exists. Name: 'row1'");
                INSERT INTO `/Root/table1` (col1, col2) VALUES (1, 'a');
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::PRECONDITION_FAILED, it.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(
                it.GetIssues().ToString(),
                StreamIndex ? "Object exists. Name: 'row1'" : "Conflict with existing key.",
                it.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(UniqIndexPkSubsetEnforced, StreamIndex) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamIndex);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/T` (
                a Int64,
                b Int64,
                v Int64,
                PRIMARY KEY (a, b),
                INDEX idx GLOBAL UNIQUE SYNC ON (a)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto it = client.ExecuteQuery(
                "UPSERT INTO `/Root/T` (a, b, v) VALUES (1, 1, 10);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        {
            auto it = client.ExecuteQuery(
                "UPSERT INTO `/Root/T` (a, b, v) VALUES (1, 2, 20);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::PRECONDITION_FAILED, it.GetIssues().ToString());
        }

        {
            auto it = client.ExecuteQuery(
                "UPSERT INTO `/Root/T` (a, b, v) VALUES (1, 1, 11);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY a, b;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[1];[11]]])", StreamResultToYson(it));
        }
    }

    Y_UNIT_TEST_TWIN(ReplaceMultipleIndexesEquivalence, StreamIndex) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamIndex);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                s1 Int64,
                s2 Int64,
                u Int64,
                data Int64,
                PRIMARY KEY (pk),
                INDEX i1 GLOBAL SYNC ON (s1),
                INDEX i2 GLOBAL SYNC ON (s2) COVER (data),
                INDEX iu GLOBAL UNIQUE SYNC ON (u)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto it = client.ExecuteQuery(R"(
                REPLACE INTO `/Root/T` (pk, s1, s2, u, data) VALUES
                    (1, 10, 20, 1000, 111),
                    (2, 11, 21, 1001, 222);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }
        {
            auto it = client.ExecuteQuery(R"(
                REPLACE INTO `/Root/T` (pk, s1, s2, u, data) VALUES
                    (1, 99, 98, 9000, 999),
                    (3, 12, 22, 1002, 333);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        const TString mainExpected =
            R"([[[999];[1];[99];[98];[9000]];[[222];[2];[11];[21];[1001]];[[333];[3];[12];[22];[1002]]])";

        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(mainExpected, StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/i2/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(
                R"([[[999];[1];[98]];[[222];[2];[21]];[[333];[3];[22]]])",
                StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/iu/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(
                R"([[[1];[9000]];[[2];[1001]];[[3];[1002]]])",
                StreamResultToYson(it));
        }

        const TString createQuery2 = R"(
            CREATE TABLE `/Root/T2` (
                pk Int64,
                s1 Int64,
                s2 Int64,
                u Int64,
                data Int64,
                PRIMARY KEY (pk),
                INDEX i1 GLOBAL SYNC ON (s1),
                INDEX i2 GLOBAL SYNC ON (s2) COVER (data),
                INDEX iu GLOBAL UNIQUE SYNC ON (u)
            );
        )";
        UNIT_ASSERT_C(session.ExecuteSchemeQuery(createQuery2).GetValueSync().GetStatus() == NYdb::EStatus::SUCCESS, "create T2");
        {
            auto it = client.ExecuteQuery(R"(
                UPSERT INTO `/Root/T2` (pk, s1, s2, u, data) VALUES
                    (1, 99, 98, 9000, 999),
                    (2, 11, 21, 1001, 222),
                    (3, 12, 22, 1002, 333);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T2` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(mainExpected, StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T2/i2/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(
                R"([[[999];[1];[98]];[[222];[2];[21]];[[333];[3];[22]]])",
                StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T2/iu/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(
                R"([[[1];[9000]];[[2];[1001]];[[3];[1002]]])",
                StreamResultToYson(it));
        }
    }

    Y_UNIT_TEST_TWIN(UpsertPartialColumnsWithCoveringIndex, StreamIndex) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamIndex);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                s Int64,
                data Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL SYNC ON (s) COVER (data)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto it = client.ExecuteQuery(
                "UPSERT INTO `/Root/T` (pk, s, data) VALUES (1, 10, 100);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }
        {
            auto it = client.ExecuteQuery(
                "UPSERT INTO `/Root/T` (pk, data) VALUES (1, 200);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[200];[1];[10]]])", StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[200];[1];[10]]])", StreamResultToYson(it));
        }

        {
            auto it = client.ExecuteQuery(
                "UPSERT INTO `/Root/T` (pk, s) VALUES (1, 11);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[200];[1];[11]]])", StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[200];[1];[11]]])", StreamResultToYson(it));
        }
    }

    Y_UNIT_TEST_TWIN(UpsertDefaultColumnWithCoveringIndex, StreamIndex) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamIndex);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                s Int64,
                data Int64 NOT NULL DEFAULT 42,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL SYNC ON (s) COVER (data)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto it = client.ExecuteQuery(
                "INSERT INTO `/Root/T` (pk, s) VALUES (1, 10);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }
        {
            auto it = client.ExecuteQuery(
                "UPSERT INTO `/Root/T` (pk, s) VALUES (2, 20);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[42;[1];[10]];[42;[2];[20]]])", StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[42;[1];[10]];[42;[2];[20]]])", StreamResultToYson(it));
        }
    }

    Y_UNIT_TEST_QUAD(PartialUpsertWithDefaultInIndexCover, StreamIndex, StreamWrite) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        auto& tableService = *settings.AppConfig.MutableTableServiceConfig();
        tableService.SetEnableIndexStreamWrite(StreamIndex);
        tableService.SetEnableStreamWrite(StreamWrite);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();

        // The index key is a prefix of the primary key, so the stream write can skip the lookup.
        AssertSuccessResult(client.ExecuteQuery(R"(
            CREATE TABLE T (
                k1 Int64,
                k2 Int64,
                d Int64 DEFAULT 42,
                p Int64,
                PRIMARY KEY (k1, k2),
                INDEX ix GLOBAL SYNC ON (k1) COVER (d, p)
            );
        )", TTxControl::NoTx()).ExtractValueSync());
        AssertSuccessResult(client.ExecuteQuery(
            "INSERT INTO T (k1, k2, d, p) VALUES (1, 1, 7, 10);",
            TTxControl::BeginTx().CommitTx()).ExtractValueSync());
        AssertSuccessResult(client.ExecuteQuery(
            "UPSERT INTO T (k1, k2, p) VALUES (1, 1, 20), (1, 2, 30);",
            TTxControl::BeginTx().CommitTx()).ExtractValueSync());

        auto result = client.ExecuteQuery(R"(
            SELECT k1, k2, d, p FROM T ORDER BY k1, k2;
            SELECT k1, k2, d, p FROM `/Root/T/ix/indexImplTable` ORDER BY k1, k2;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        AssertSuccessResult(result);
        const TString expected = R"([[[1];[1];[7];[20]];[[1];[2];[42];[30]]])";
        CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)), "main table");
        CompareYson(expected, FormatResultSetYson(result.GetResultSet(1)), "index implementation table");
    }

    void CheckDuplicateUpsertsWithSequence(bool streamWrite, TStringBuf primaryKey, TStringBuf index,
            bool returning = false) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        auto& tableService = *settings.AppConfig.MutableTableServiceConfig();
        tableService.SetEnableIndexStreamWrite(true);
        tableService.SetEnableStreamWrite(streamWrite);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto sessionResult = client.GetSession().ExtractValueSync();
        AssertSuccessResult(sessionResult);
        auto session = sessionResult.GetSession();

        for (const auto* table : {"BatchRows", "SingleRows"}) {
            AssertSuccessResult(session.ExecuteQuery(TStringBuilder()
                << "CREATE TABLE " << table << " (k1 Int64, k2 Int64, d Serial, p Int64, PRIMARY KEY ("
                << primaryKey << "), INDEX ix GLOBAL SYNC ON " << index << ");", TTxControl::NoTx()).ExtractValueSync());
            AssertSuccessResult(session.ExecuteQuery(TStringBuilder()
                << "INSERT INTO " << table << " (k1,k2,d,p) VALUES (1,1,77,5);",
                TTxControl::BeginTx().CommitTx()).ExtractValueSync());
        }

        auto upsert = [&](TStringBuf table, TStringBuf columns, const TVector<TString>& values) {
            auto begin = session.BeginTransaction(TTxSettings::SerializableRW()).ExtractValueSync();
            AssertSuccessResult(begin);
            auto tx = begin.GetTransaction();
            TVector<TString> returned;
            for (const auto& valueList : values) {
                auto result = session.ExecuteQuery(TStringBuilder()
                    << "UPSERT INTO " << table << " (" << columns << ") VALUES " << valueList
                    << (returning ? " RETURNING d, p;" : ";"), TTxControl::Tx(tx)).ExtractValueSync();
                AssertSuccessResult(result);
                if (returning) {
                    auto parser = result.GetResultSetParser(0);
                    while (parser.TryNextRow()) {
                        returned.push_back(TStringBuilder() << FormatValueYson(parser.GetValue(0))
                            << "," << FormatValueYson(parser.GetValue(1)));
                    }
                }
            }
            AssertSuccessResult(tx.Commit().ExtractValueSync());
            Sort(returned); // RETURNING does not guarantee row order.
            return returned;
        };
        auto read = [&](TStringBuf path) {
            auto result = session.ExecuteQuery(TStringBuilder() << "SELECT k1,k2,d,p FROM `/Root/" << path
                << "` ORDER BY k1,k2,d,p;", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            AssertSuccessResult(result);
            return FormatResultSetYson(result.GetResultSet(0));
        };
        auto compareUpserts = [&](TStringBuf columns, const TVector<TString>& values) {
            const auto reference = upsert("SingleRows", columns, values);
            const auto actual = upsert("BatchRows", columns, {JoinSeq(", ", values)});
            UNIT_ASSERT_VALUES_EQUAL(reference.size(), returning ? values.size() : 0);
            UNIT_ASSERT_VALUES_EQUAL(actual, reference);
            const TString expected = read("SingleRows");
            CompareYson(expected, read("SingleRows/ix/indexImplTable"), "index after single-row UPSERTs");
            CompareYson(expected, read("BatchRows"), "main table after multi-row UPSERT");
            CompareYson(expected, read("BatchRows/ix/indexImplTable"), "index after multi-row UPSERT");
        };

        // Omitting a Serial PK generates distinct full keys. Supplying it explicitly below
        // also exercises real repeated keys for those schemas.
        compareUpserts("k1,k2,p", {"(1,2,10)", "(1,1,11)", "(1,3,12)", "(1,2,20)", "(1,1,21)"});
        compareUpserts("k1,k2,d,p", {"(1,1,77,31)", "(1,2,50,32)", "(1,2,60,33)", "(1,1,77,34)"});
    }

    Y_UNIT_TEST_TWIN(DuplicateUpsertSequenceInCover, StreamWrite) {
        CheckDuplicateUpsertsWithSequence(StreamWrite, "k1,k2", "(k1) COVER (d,p)");
    }

    Y_UNIT_TEST_TWIN(DuplicateUpsertSequenceInSecondaryKey, StreamWrite) {
        CheckDuplicateUpsertsWithSequence(StreamWrite, "k1,k2", "(d) COVER (p)");
    }

    Y_UNIT_TEST_TWIN(DuplicateUpsertSequenceInPrimaryKey, StreamWrite) {
        CheckDuplicateUpsertsWithSequence(StreamWrite, "k1,k2,d", "(k1) COVER (p)");
    }

    Y_UNIT_TEST_TWIN(DuplicateUpsertSequenceInBothKeys, StreamWrite) {
        CheckDuplicateUpsertsWithSequence(StreamWrite, "k1,k2,d", "(d,k1) COVER (p)");
    }

    Y_UNIT_TEST_TWIN(DuplicateUpsertSequenceInCoverWithReturning, StreamWrite) {
        CheckDuplicateUpsertsWithSequence(StreamWrite, "k1,k2", "(p) COVER (d)", true);
    }

    void CheckFourDuplicateUpsertsReturning(bool streamWrite, TStringBuf index, bool serialInPrimaryKey = false) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        auto& tableService = *settings.AppConfig.MutableTableServiceConfig();
        tableService.SetEnableIndexStreamWrite(true);
        tableService.SetEnableStreamWrite(streamWrite);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        AssertSuccessResult(client.ExecuteQuery(TStringBuilder()
            << "CREATE TABLE T (k Int32 NOT NULL, d Serial, p Int32 NOT NULL, PRIMARY KEY ("
            << (serialInPrimaryKey ? "k,d" : "k") << "), INDEX ix " << index << ");",
            TTxControl::NoTx()).ExtractValueSync());

        // Explicit d leaves the sequence at 1. Its second candidate, 2, already belongs to another PK.
        AssertSuccessResult(client.ExecuteQuery("INSERT INTO T (k,d,p) VALUES (99,2,90);",
            TTxControl::BeginTx().CommitTx()).ExtractValueSync());

        // Omitting a Serial PK would generate four distinct keys instead of four updates to the same row.
        const TStringBuf input = serialInPrimaryKey
            ? "(k,d,p) VALUES (7,1,10),(7,1,40),(7,1,30),(7,1,20)"
            : "(k,p) VALUES (7,10),(7,40),(7,30),(7,20)";
        auto upsert = client.ExecuteQuery(TStringBuilder() << "UPSERT INTO T " << input << " RETURNING k,d,p;",
            TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        AssertSuccessResult(upsert);
        CompareYsonUnordered("[[7;1;10];[7;1;40];[7;1;30];[7;1;20]]", FormatResultSetYson(upsert.GetResultSet(0)));

        auto stored = client.ExecuteQuery(R"(
            SELECT k,d,p FROM T ORDER BY k;
            SELECT k,d,p FROM `/Root/T/ix/indexImplTable` ORDER BY k;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        AssertSuccessResult(stored);
        const TString expected = "[[7;1;20];[99;2;90]]";
        CompareYson(expected, FormatResultSetYson(stored.GetResultSet(0)), "main table");
        CompareYson(expected, FormatResultSetYson(stored.GetResultSet(1)), "index implementation table");
    }

    Y_UNIT_TEST_TWIN(FourDuplicateUpsertsReturningSerialInPrimaryKey, StreamWrite) {
        CheckFourDuplicateUpsertsReturning(StreamWrite, "GLOBAL SYNC ON (k) COVER (p)", /* serialInPrimaryKey */ true);
    }

    Y_UNIT_TEST_TWIN(FourDuplicateUpsertsReturningSerialInSecondaryKey, StreamWrite) {
        CheckFourDuplicateUpsertsReturning(StreamWrite, "GLOBAL SYNC ON (d) COVER (p)");
    }

    Y_UNIT_TEST_TWIN(FourDuplicateUpsertsReturningSerialInBothKeys, StreamWrite) {
        CheckFourDuplicateUpsertsReturning(StreamWrite, "GLOBAL SYNC ON (d) COVER (p)", /* serialInPrimaryKey */ true);
    }

    Y_UNIT_TEST_TWIN(FourDuplicateUpsertsReturningSerialInCover, StreamWrite) {
        CheckFourDuplicateUpsertsReturning(StreamWrite, "GLOBAL SYNC ON (p) COVER (d)");
    }

    Y_UNIT_TEST_TWIN(FourDuplicateUpsertsReturningSerialInUniqueKey, StreamWrite) {
        CheckFourDuplicateUpsertsReturning(StreamWrite, "GLOBAL UNIQUE SYNC ON (d) COVER (p)");
    }

    void CheckDuplicateUpsertReturningTwoSequences(bool streamWrite, bool withIndexes) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        auto& tableService = *settings.AppConfig.MutableTableServiceConfig();
        tableService.SetEnableIndexStreamWrite(true);
        tableService.SetEnableStreamWrite(streamWrite);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        for (const auto* path : {"/Root/BatchRows", "/Root/SingleRows"}) {
            NYdb::NTable::TSequenceDescription a;
            NYdb::NTable::TSequenceDescription b;
            a.StartValue = 10;
            b.StartValue = 1000;
            auto builder = db.GetTableBuilder();
            builder.AddNonNullableColumn("k", EPrimitiveType::Int32)
                .AddNonNullableColumn("k2", EPrimitiveType::Int32)
                .AddSerialColumn("a", EPrimitiveType::Int32, a)
                .AddSerialColumn("b", EPrimitiveType::Int32, b)
                .AddNonNullableColumn("p", EPrimitiveType::Int32)
                .SetPrimaryKeyColumns({"k", "k2"});
            if (withIndexes) {
                builder.AddSyncSecondaryIndex("ix_a", {"k"}, {"a", "p"});
                builder.AddSyncSecondaryIndex("ix_b", {"k2"}, {"b", "p"});
            }
            AssertSuccessResult(session.CreateTable(path, builder.Build()).GetValueSync());
        }

        auto client = kikimr.GetQueryClient();
        auto query = [&](const TString& sql) {
            auto result = client.ExecuteQuery(sql, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            AssertSuccessResult(result);
            return result.GetResultSet(0);
        };
        auto upsert = [&](TStringBuf table, TStringBuf values) {
            return query(TStringBuilder() << "UPSERT INTO " << table << " (k,k2,p) VALUES " << values
                << (withIndexes ? " RETURNING k,p;" : " RETURNING a,b,p;"));
        };
        const auto first = upsert("SingleRows", "(1,7,10)");
        const auto second = upsert("SingleRows", "(1,7,20)");
        const auto batch = upsert("BatchRows", "(1,7,10),(1,7,20)");
        if (withIndexes) {
            // Both indexes need the stored sequences even though RETURNING only projects explicit columns.
            CompareYsonUnordered("[[1;10];[1;20]]", FormatResultSetYson(batch));
            CompareYson("[[1;10]]", FormatResultSetYson(first));
            CompareYson("[[1;20]]", FormatResultSetYson(second));
            for (const auto* column : {"a", "b"}) {
                auto readIndex = [&](TStringBuf table) {
                    return FormatResultSetYson(query(TStringBuilder() << "SELECT " << column << ",p FROM `/Root/"
                        << table << "/ix_" << column << "/indexImplTable`;"));
                };
                CompareYson(readIndex("SingleRows"), readIndex("BatchRows"));
            }
        } else {
            CompareYsonUnordered("[[10;1000;10];[10;1000;20]]", FormatResultSetYson(batch));
            CompareYson("[[10;1000;10]]", FormatResultSetYson(first));
            CompareYson("[[10;1000;20]]", FormatResultSetYson(second));
        }
        const auto expected = FormatResultSetYson(query("SELECT a,b,p FROM SingleRows;"));
        CompareYson("[[10;1000;20]]", expected);
        CompareYson(expected, FormatResultSetYson(query("SELECT a,b,p FROM BatchRows;")));
    }

    Y_UNIT_TEST_TWIN(DuplicateUpsertReturningTwoSequencesWithoutIndex, StreamWrite) {
        CheckDuplicateUpsertReturningTwoSequences(StreamWrite, false);
    }

    Y_UNIT_TEST_TWIN(DuplicateUpsertReturningExplicitColumnsWithTwoIndexes, StreamWrite) {
        CheckDuplicateUpsertReturningTwoSequences(StreamWrite, true);
    }

    Y_UNIT_TEST_TWIN(DuplicateUpsertReturningExplicitAndOmittedSerial, StreamWrite) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        auto& tableService = *settings.AppConfig.MutableTableServiceConfig();
        tableService.SetEnableIndexStreamWrite(true);
        tableService.SetEnableStreamWrite(StreamWrite);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        AssertSuccessResult(client.ExecuteQuery(R"(
            CREATE TABLE T (
                k Int32 NOT NULL, a Serial, b Serial, PRIMARY KEY (k),
                INDEX ix GLOBAL SYNC ON (a) COVER (b)
            );
        )", TTxControl::NoTx()).ExtractValueSync());

        auto upsert = client.ExecuteQuery("UPSERT INTO T (k,a) VALUES (7,10),(7,20) RETURNING a,b;",
            TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        AssertSuccessResult(upsert);
        // Only the omitted b inherits the first row's generated value.
        CompareYsonUnordered("[[10;1];[20;1]]", FormatResultSetYson(upsert.GetResultSet(0)));

        auto stored = client.ExecuteQuery(R"(
            SELECT k,a,b FROM T;
            SELECT k,a,b FROM `/Root/T/ix/indexImplTable`;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        AssertSuccessResult(stored);
        const TString expected = "[[7;20;1]]";
        CompareYson(expected, FormatResultSetYson(stored.GetResultSet(0)), "main table");
        CompareYson(expected, FormatResultSetYson(stored.GetResultSet(1)), "index implementation table");
    }

    Y_UNIT_TEST_QUAD(DuplicateUpsertLooksUpOmittedSerial, WithIndex, StreamWrite) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        auto& tableService = *settings.AppConfig.MutableTableServiceConfig();
        tableService.SetEnableIndexStreamWrite(true);
        tableService.SetEnableStreamWrite(StreamWrite);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto execute = [&](const TString& sql, const TTxControl& tx) {
            auto result = kikimr.RunCall([&] { return client.ExecuteQuery(sql, tx).ExtractValueSync(); });
            AssertSuccessResult(result);
            return result;
        };
        execute(TStringBuilder() << "CREATE TABLE T (k Int32 NOT NULL, k2 Serial, d Serial, "
            << "v Int32 NOT NULL DEFAULT 42, p Int32 NOT NULL, PRIMARY KEY (k,k2)"
            << (WithIndex ? ", INDEX ix GLOBAL SYNC ON (k) COVER (v,p)" : "") << ");", TTxControl::NoTx());
        execute("INSERT INTO T (k,k2,d,v,p) VALUES (9,5,77,17,0);", TTxControl::BeginTx().CommitTx());

        auto& server = kikimr.GetTestServer();
        auto& runtime = *server.GetRuntime();
        const auto description = DescribeTable(&server, runtime.AllocateEdgeActor(), "/Root/T").GetPathDescription();
        THashSet<ui32> readColumns;
        THashMap<i32, size_t> mainKeyReads;
        const auto observer = runtime.AddObserver<TEvDataShard::TEvRead>([&](TEvDataShard::TEvRead::TPtr& ev) {
            const auto& read = ev->Get()->Record;
            if (read.GetTableId().GetTableId() == description.GetSelf().GetPathId()
                    && read.GetTableId().GetOwnerId() == description.GetSelf().GetSchemeshardId()) {
                readColumns.insert(read.GetColumns().begin(), read.GetColumns().end());
                for (const auto& key : ev->Get()->Keys) {
                    ++mainKeyReads[key.GetCells().front().AsValue<i32>()];
                }
            }
        });

        // The index key alone needs no lookup, and neither the index nor RETURNING mentions d.
        const TStringBuf returning = WithIndex ? "" : " RETURNING p";
        const auto result = execute(TStringBuilder() << "UPSERT INTO T (k,k2,p) VALUES "
            << "(7,5,10),(9,5,11),(7,5,20)" << returning << ";", TTxControl::BeginTx().CommitTx());
        const auto& columns = description.GetTable().GetColumns();
        const auto* serial = FindIfPtr(columns, [](const auto& column) { return column.GetName() == "d"; });
        UNIT_ASSERT(serial);
        UNIT_ASSERT_C(readColumns.contains(serial->GetId()), "Main-table lookup must read the omitted d");
        UNIT_ASSERT_VALUES_EQUAL(mainKeyReads.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(mainKeyReads.at(7), 1);
        UNIT_ASSERT_VALUES_EQUAL(mainKeyReads.at(9), 1);
        if (!WithIndex) {
            CompareYsonUnordered("[[10];[11];[20]]", FormatResultSetYson(result.GetResultSet(0)));
        }
        const auto stored = execute("SELECT k,d,v,p FROM T ORDER BY k;", TTxControl::BeginTx().CommitTx());
        CompareYson("[[7;1;42;20];[9;77;17;11]]", FormatResultSetYson(stored.GetResultSet(0)));
        if (WithIndex) {
            const auto index = execute("SELECT k,v,p FROM `/Root/T/ix/indexImplTable` ORDER BY k;", TTxControl::BeginTx().CommitTx());
            CompareYson("[[7;42;20];[9;17;11]]", FormatResultSetYson(index.GetResultSet(0)));
        }

        // Only the PK sequence and a literal DEFAULT are omitted.
        readColumns.clear();
        execute(TStringBuilder() << "UPSERT INTO T (k,d,p) VALUES (8,88,30)" << returning << ";",
            TTxControl::BeginTx().CommitTx());
        UNIT_ASSERT_C(readColumns.empty(), "A generated primary key alone must not force a lookup");
        if (!WithIndex) {
            // A plain UPSERT can leave the omitted non-key Serial to DataShard.
            execute("UPSERT INTO T (k,k2,p) VALUES (9,5,40);", TTxControl::BeginTx().CommitTx());
            UNIT_ASSERT_C(readColumns.empty(), "A plain UPSERT must not force a lookup for d");
        }
    }

    Y_UNIT_TEST_TWIN(ConditionalUpdateIndexKeyChangeAndNoChange, StreamIndex) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamIndex);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                s Int64,
                tag Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL SYNC ON (s)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto it = client.ExecuteQuery(R"(
                UPSERT INTO `/Root/T` (pk, s, tag) VALUES
                    (1, 10, 0),
                    (2, 20, 0),
                    (3, 30, 1);
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }
        {
            auto it = client.ExecuteQuery(
                "UPDATE `/Root/T` SET s = s + 100 WHERE tag = 0;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[110];[0]];[[2];[120];[0]];[[3];[30];[1]]])", StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[110]];[[2];[120]];[[3];[30]]])", StreamResultToYson(it));
        }
    }

    Y_UNIT_TEST_TWIN(ConditionalUpdateConcurrentDelete, StreamIndex) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamIndex);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                s Int64,
                v Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL SYNC ON (s)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();
        {
            auto it = client.ExecuteQuery(
                "UPSERT INTO `/Root/T` (pk, s, v) VALUES (1, 10, 100);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        auto session1 = client.GetSession().GetValueSync().GetSession();
        auto session2 = client.GetSession().GetValueSync().GetSession();

        auto r1 = session1.ExecuteQuery(R"(
            PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
            UPDATE `/Root/T` SET v = 200 WHERE pk = 1;
        )", NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::SnapshotRW())).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r1.GetStatus(), EStatus::SUCCESS, r1.GetIssues().ToString());
        auto tx1 = r1.GetTransaction();
        UNIT_ASSERT(tx1);

        auto r2 = session2.ExecuteQuery(R"(
            DELETE FROM `/Root/T` WHERE pk = 1;
        )", NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::SnapshotRW()).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r2.GetStatus(), EStatus::SUCCESS, r2.GetIssues().ToString());

        auto c1 = session1.ExecuteQuery(R"(
            SELECT * FROM `/Root/T`;
        )", NYdb::NQuery::TTxControl::Tx(*tx1).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(c1.GetStatus(), EStatus::ABORTED, c1.GetIssues().ToString());

        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([])", StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([])", StreamResultToYson(it));
        }
    }

    // Establish a deterministic two-transaction overlap without sleeps or racing futures. Transaction 1
    // stages its write without committing. Transaction 2 targets a different main-table partition but the
    // same unique key and commits first; transaction 1's later commit must then abort on validation. This
    // exercises both the legacy and stream index-write paths and verifies that the loser leaves neither a
    // main row nor a partial index row.
    Y_UNIT_TEST_TWIN(ConcurrentTransactionsConflictOnUniqueKey, StreamIndex) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamIndex);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto tableSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto createResult = tableSession.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                u Int64,
                payload Utf8,
                PRIMARY KEY (pk),
                INDEX uniq GLOBAL UNIQUE SYNC ON (u)
            ) WITH (
                PARTITION_AT_KEYS = (0)
            );
        )").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(createResult.GetStatus(), EStatus::SUCCESS, createResult.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();
        auto session1 = client.GetSession().GetValueSync().GetSession();
        auto session2 = client.GetSession().GetValueSync().GetSession();

        auto first = session1.ExecuteQuery(R"(
            PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
            INSERT INTO `/Root/T` (pk, u, payload) VALUES (-1, 42, "first-aborted");
        )", TTxControl::BeginTx(TTxSettings::SnapshotRW())).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(first.GetStatus(), EStatus::SUCCESS, first.GetIssues().ToString());
        auto tx1 = first.GetTransaction();
        UNIT_ASSERT_C(tx1 && tx1->IsActive(), "the first transaction must remain open until validation");

        auto second = session2.ExecuteQuery(R"(
            PRAGMA kikimr.KqpForceImmediateEffectsExecution="true";
            INSERT INTO `/Root/T` (pk, u, payload) VALUES (1, 42, "second-winner");
        )", TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(second.GetStatus(), EStatus::SUCCESS, second.GetIssues().ToString());

        auto commit = tx1->Commit().ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::ABORTED, commit.GetIssues().ToString());

        auto main = client.StreamExecuteQuery(R"(
            SELECT pk, u, payload FROM `/Root/T` ORDER BY pk;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(main.GetStatus(), EStatus::SUCCESS, main.GetIssues().ToString());
        CompareYson(R"([[[1];[42];["second-winner"]]])", StreamResultToYson(main));

        auto index = client.StreamExecuteQuery(R"(
            SELECT u, pk FROM `/Root/T/uniq/indexImplTable` ORDER BY u, pk;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(index.GetStatus(), EStatus::SUCCESS, index.GetIssues().ToString());
        CompareYson(R"([[[42];[1]]])", StreamResultToYson(index));
    }

    void CheckInteractiveIndexWrites(bool enableIndexStreamWrite, bool unique,
            const TVector<TString>& statements, const TString& expected) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(enableIndexStreamWrite);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto sessionResult = client.GetSession().ExtractValueSync();
        AssertSuccessResult(sessionResult);
        auto session = sessionResult.GetSession();

        AssertSuccessResult(session.ExecuteQuery(TStringBuilder()
            << "CREATE TABLE T (pk Int64, s Int64, v Int64, PRIMARY KEY (pk), INDEX idx GLOBAL "
            << (unique ? "UNIQUE " : "") << "SYNC ON (s) COVER (v));",
            TTxControl::NoTx()).ExtractValueSync());
        AssertSuccessResult(session.ExecuteQuery(
            "INSERT INTO T (pk, s, v) VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300);",
            TTxControl::BeginTx().CommitTx()).ExtractValueSync());

        // Keep writes in separate requests without an intervening SELECT that could flush pending writes.
        auto begin = session.BeginTransaction(TTxSettings::SerializableRW()).ExtractValueSync();
        AssertSuccessResult(begin);
        auto tx = begin.GetTransaction();
        for (const auto& statement : statements) {
            auto result = session.ExecuteQuery(statement, TTxControl::Tx(tx)).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), statement << " " << result.GetIssues().ToString());
        }
        AssertSuccessResult(tx.Commit().ExtractValueSync());

        // Read the implementation table directly so a stale key or COVER value cannot be hidden by a lookup.
        auto stored = session.ExecuteQuery(R"(
            SELECT pk, s, v FROM T ORDER BY pk, s;
            SELECT pk, s, v FROM `/Root/T/idx/indexImplTable` ORDER BY pk, s;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        AssertSuccessResult(stored);
        CompareYson(expected, FormatResultSetYson(stored.GetResultSet(0)), "main table");
        CompareYson(expected, FormatResultSetYson(stored.GetResultSet(1)), "index implementation table");
    }

    Y_UNIT_TEST_TWIN(InteractiveReuseUniqueKeysAfterUpdate, EnableIndexStreamWrite) {
        CheckInteractiveIndexWrites(EnableIndexStreamWrite, /* unique */ true, {
            "UPDATE T SET s = 40 WHERE pk = 1;",
            "UPDATE T SET s = 10 WHERE pk = 2;",
            "UPDATE T SET s = 20 WHERE pk = 3;",
        }, R"([[[1];[40];[100]];[[2];[10];[200]];[[3];[20];[300]]])");
    }

    Y_UNIT_TEST_TWIN(InteractiveRestoreIndexKey, EnableIndexStreamWrite) {
        // The restored entry must keep the new COVER value, and pk = 2 must keep its entry at s = 20.
        CheckInteractiveIndexWrites(EnableIndexStreamWrite, /* unique */ false, {
            "UPDATE T SET s = 20, v = 101 WHERE pk = 1;",
            "UPDATE T SET s = s - 10 WHERE pk = 1;",
        }, R"([[[1];[10];[101]];[[2];[20];[200]];[[3];[30];[300]]])");
    }

    Y_UNIT_TEST_TWIN(InteractiveRestoreIndexKeyFromNull, EnableIndexStreamWrite) {
        CheckInteractiveIndexWrites(EnableIndexStreamWrite, /* unique */ false, {
            "UPDATE T SET s = NULL, v = 101 WHERE pk = 1;",
            "UPDATE T SET s = 10, v = v + 1 WHERE pk = 1 AND s IS NULL;",
        }, R"([[[1];[10];[102]];[[2];[20];[200]];[[3];[30];[300]]])");
    }

    Y_UNIT_TEST_TWIN(InteractiveDeleteAndReinsertSamePk, EnableIndexStreamWrite) {
        CheckInteractiveIndexWrites(EnableIndexStreamWrite, /* unique */ false, {
            "DELETE FROM T WHERE pk = 1;",
            "INSERT INTO T (pk, s, v) VALUES (1, 40, 103);",
        }, R"([[[1];[40];[103]];[[2];[20];[200]];[[3];[30];[300]]])");
    }

    Y_UNIT_TEST_TWIN(UpdateIndexedColumnToNullAndBack, EnableIndexStreamWrite) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                s Int64,
                v Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL SYNC ON (s)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto it = client.ExecuteQuery(
                "UPSERT INTO `/Root/T` (pk, s, v) VALUES (1, 10, 100);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        // UPDATE indexed column to NULL
        {
            auto it = client.ExecuteQuery(
                "UPDATE `/Root/T` SET s = NULL WHERE pk = 1;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];#;[100]]])", StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];#]])", StreamResultToYson(it));
        }

        // UPDATE indexed column back from NULL to a value
        {
            auto it = client.ExecuteQuery(
                "UPDATE `/Root/T` SET s = 20 WHERE pk = 1;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[20];[100]]])", StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[20]]])", StreamResultToYson(it));
        }
    }

    Y_UNIT_TEST_TWIN(UpdatePreservesDefaultOnIndexedColumn, EnableIndexStreamWrite) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                s Int64 DEFAULT 42,
                v Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL SYNC ON (s)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        // INSERT without specifying s — DEFAULT 42 should be applied
        {
            auto it = client.ExecuteQuery(
                "INSERT INTO `/Root/T` (pk, v) VALUES (1, 100);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[42];[100]]])", StreamResultToYson(it));
        }

        // UPDATE v only — s should preserve its value (42), not be reset to DEFAULT
        {
            auto it = client.ExecuteQuery(
                "UPDATE `/Root/T` SET v = 200 WHERE pk = 1;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[42];[200]]])", StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[42]]])", StreamResultToYson(it));
        }
    }

    Y_UNIT_TEST_TWIN(ReplaceDefaultColumn, EnableIndexStreamWrite) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                s Int64 DEFAULT 42,
                v Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL SYNC ON (s)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        // Initial INSERT with explicit s
        {
            auto it = client.ExecuteQuery(
                "INSERT INTO `/Root/T` (pk, s, v) VALUES (1, 10, 100);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        // REPLACE omitting s — should reset to DEFAULT (42), not old value (10)
        {
            auto it = client.ExecuteQuery(
                "REPLACE INTO `/Root/T` (pk, v) VALUES (1, 200);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[42];[200]]])", StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[42]]])", StreamResultToYson(it));
        }
    }

    Y_UNIT_TEST_TWIN(MultiRowUpsertMixedDefaultIndexedColumn, EnableIndexStreamWrite) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                s Int64 DEFAULT 42,
                v Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL SYNC ON (s)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        // Insert existing row with explicit s=10
        {
            auto it = client.ExecuteQuery(
                "UPSERT INTO `/Root/T` (pk, s, v) VALUES (1, 10, 100);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        // Multi-row UPSERT: row 1 is existing (DEFAULT should NOT apply, s stays 10),
        // row 2 is new (DEFAULT 42 should apply)
        {
            auto it = client.ExecuteQuery(
                "UPSERT INTO `/Root/T` (pk, v) VALUES (1, 200), (2, 300);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            // Existing row: s=10 (not DEFAULT), new row: s=42 (DEFAULT applied)
            CompareYson(R"([[[1];[10];[200]];[[2];[42];[300]]])", StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[10]];[[2];[42]]])", StreamResultToYson(it));
        }
    }

    Y_UNIT_TEST_TWIN(ConditionalUpdateIndexKeyChangeWithReturning, EnableIndexStreamWrite) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                s Int64,
                v Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL SYNC ON (s)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto it = client.ExecuteQuery(
                "UPSERT INTO `/Root/T` (pk, s, v) VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        // Conditional UPDATE changing index key (s) for multiple rows + RETURNING
        {
            auto it = client.ExecuteQuery(
                "UPDATE `/Root/T` SET s = s + 100 WHERE v >= 200 RETURNING pk, s, v;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            // RETURNING order is implementation-defined, verify row count
            auto resultSet = it.GetResultSet(0);
            UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 2);
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[10];[100]];[[2];[120];[200]];[[3];[130];[300]]])", StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[10]];[[2];[120]];[[3];[130]]])", StreamResultToYson(it));
        }
    }

    Y_UNIT_TEST_TWIN(UpdateIndexKeyChangeWithReturningVerifyIndex, EnableIndexStreamWrite) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                s Int64,
                v Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL SYNC ON (s)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        {
            auto it = client.ExecuteQuery(
                "UPSERT INTO `/Root/T` (pk, s, v) VALUES (1, 10, 100);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        // UPDATE changing index key + RETURNING
        {
            auto it = client.StreamExecuteQuery(
                "UPDATE `/Root/T` SET s = 20 WHERE pk = 1 RETURNING pk, s, v;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            CompareYson(R"([[[1];[20];[100]]])", StreamResultToYson(it));
        }

        // Verify main table
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[20];[100]]])", StreamResultToYson(it));
        }

        // Verify index table reflects the new key
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[20]]])", StreamResultToYson(it));
        }
    }

    Y_UNIT_TEST_TWIN(ReplaceDefaultColumnExistingRow, EnableIndexStreamWrite) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                s Int64 DEFAULT 42,
                v Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL SYNC ON (s)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        // Insert with explicit s=99
        {
            auto it = client.ExecuteQuery(
                "INSERT INTO `/Root/T` (pk, s, v) VALUES (1, 99, 100);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }
        // Verify index has s=99
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[99]]])", StreamResultToYson(it));
        }

        // REPLACE existing row omitting s — should reset to DEFAULT 42
        {
            auto it = client.ExecuteQuery(
                "REPLACE INTO `/Root/T` (pk, v) VALUES (1, 200);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[42];[200]]])", StreamResultToYson(it));
        }
        // Index table should now have s=42 (DEFAULT), not s=99
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[42]]])", StreamResultToYson(it));
        }
    }

    Y_UNIT_TEST_TWIN(DefaultNotNullIndexedColumn, EnableIndexStreamWrite) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                s Int64 NOT NULL DEFAULT 42,
                v Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL SYNC ON (s)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        // INSERT omitting s — NOT NULL DEFAULT should apply
        {
            auto it = client.ExecuteQuery(
                "INSERT INTO `/Root/T` (pk, v) VALUES (1, 100);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];42;[100]]])", StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];42]])", StreamResultToYson(it));
        }

        // UPSERT new row omitting s — NOT NULL DEFAULT should apply
        {
            auto it = client.ExecuteQuery(
                "UPSERT INTO `/Root/T` (pk, v) VALUES (2, 200);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];42;[100]];[[2];42;[200]]])", StreamResultToYson(it));
        }
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];42];[[2];42]])", StreamResultToYson(it));
        }
    }

    Y_UNIT_TEST_TWIN(DefaultOnIndexedColumnWithReturning, EnableIndexStreamWrite) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                s Int64 DEFAULT 42,
                v Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL SYNC ON (s)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        // INSERT omitting indexed column (s has DEFAULT 42) + RETURNING s
        {
            auto it = client.StreamExecuteQuery(
                "INSERT INTO `/Root/T` (pk, v) VALUES (1, 100) RETURNING pk, s, v;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            CompareYson(R"([[[1];[42];[100]]])", StreamResultToYson(it));
        }
        // Verify index table got DEFAULT value
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[42]]])", StreamResultToYson(it));
        }

        // UPSERT existing row
        {
            auto it = client.StreamExecuteQuery(
                "UPSERT INTO `/Root/T` (pk, s, v) VALUES (1, 100, 200) RETURNING pk, s, v;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            CompareYson(R"([[[1];[100];[200]]])", StreamResultToYson(it));
        }
        // Verify index table
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[100]]])", StreamResultToYson(it));
        }

        // UPSERT new row omitting indexed column + RETURNING s
        {
            auto it = client.StreamExecuteQuery(
                "UPSERT INTO `/Root/T` (pk, v) VALUES (2, 200) RETURNING pk, s, v;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            CompareYson(R"([[[2];[42];[200]]])", StreamResultToYson(it));
        }
        // Verify index table
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[100]];[[2];[42]]])", StreamResultToYson(it));
        }

        // REPLACE existing row omitting indexed column + RETURNING s (should get DEFAULT)
        {
            auto it = client.StreamExecuteQuery(
                "REPLACE INTO `/Root/T` (pk, v) VALUES (1, 300) RETURNING pk, s, v;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            CompareYson(R"([[[1];[42];[300]]])", StreamResultToYson(it));
        }
        // Verify index table still has DEFAULT value
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[42]];[[2];[42]]])", StreamResultToYson(it));
        }
    }

    Y_UNIT_TEST_TWIN(UpdateSetIndexedColumnToDefaultWithReturning, EnableIndexStreamWrite) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);

        TKikimrRunner kikimr(settings);
        Tests::NCommon::TLoggerInit(kikimr).Initialize();

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString createQuery = R"(
            CREATE TABLE `/Root/T` (
                pk Int64,
                s Int64 DEFAULT 42,
                v Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL SYNC ON (s)
            );
        )";
        auto result = session.ExecuteSchemeQuery(createQuery).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        auto client = kikimr.GetQueryClient();

        // Insert with explicit s=99
        {
            auto it = client.ExecuteQuery(
                "UPSERT INTO `/Root/T` (pk, s, v) VALUES (1, 99, 100);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        }

        // UPDATE SET s to explicit DEFAULT value + RETURNING
        {
            auto it = client.ExecuteQuery(
                "UPDATE `/Root/T` SET s = 42 WHERE pk = 1 RETURNING pk, s, v;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            CompareYson(R"([[[1];[42];[100]]])", FormatResultSetYson(it.GetResultSet(0)));
        }
        // Verify main table
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[42];[100]]])", StreamResultToYson(it));
        }
        // Verify index table reflects DEFAULT
        {
            auto it = client.StreamExecuteQuery(
                "SELECT * FROM `/Root/T/idx/indexImplTable` ORDER BY pk;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(it.GetStatus(), EStatus::SUCCESS, it.GetIssues().ToString());
            CompareYson(R"([[[1];[42]]])", StreamResultToYson(it));
        }
    }
}
}
}
