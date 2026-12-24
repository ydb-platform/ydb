#include <ydb/core/kqp/ut/common/columnshard.h>
#include <ydb/core/tx/columnshard/test_helper/controllers.h>
#include <ydb/core/wrappers/fake_storage.h>
#include <ydb/library/aws_init/aws.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>

#include <library/cpp/testing/hook/hook.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/string/subst.h>

#include <map>

namespace NKikimr::NKqp::NNullablePk {

using namespace NYdb;
using namespace NYdb::NQuery;

namespace {

TString TimestampLiteral(const TInstant instant) {
    return TStringBuilder() << "CAST(" << instant.MicroSeconds() << "ul AS Timestamp)";
}

}   // namespace

Y_TEST_HOOK_BEFORE_RUN(InitAwsAPI) {
    NKikimr::InitAwsAPI();
}

Y_TEST_HOOK_AFTER_RUN(ShutdownAwsAPI) {
    NKikimr::ShutdownAwsAPI();
}

Y_UNIT_TEST_SUITE(KqpOlapNullablePkTiering) {
    // Eviction to an S3 tier by the nullable first key column. A portion goes to the tier once its newest timestamp is
    // old enough, with the rows that have no timestamp, and stays readable. A portion with nothing but NULL
    // timestamps has no age and stays where it is.
    Y_UNIT_TEST(EvictionByNullableFirstKeyColumn) {
        auto controller = NYDBTest::TControllers::RegisterCSControllerGuard<NOlap::TWaitCompactionController>();
        // The portions are evicted as they are written. Compaction would merge them into one that is not old.
        controller->SetSkipSpecialCheckForEvict(true);
        controller->DisableBackground(NYDBTest::ICSController::EBackground::Compaction);

        auto settings = TKikimrSettings().SetWithSampleTables(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
        settings.AppConfig.MutableColumnShardConfig()->SetAllowNullableColumnsInPK(true);
        TTestHelper helper(settings);
        Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->SetSecretKey("fakeSecret");
        auto client = helper.GetKikimr().GetQueryClient();

        const TString path = "/Root/tiered";
        const TString tierPath = "/Root/tier1";
        const TString defaultTier = "__DEFAULT";

        const auto run = [&](const TString& sql) {
            return client.ExecuteQuery(sql, TTxControl::BeginTx().CommitTx()).GetValueSync();
        };
        // `$T` stands for the table
        const auto select = [&](TString sql) {
            SubstGlobal(sql, "$T", "`" + path + "`");
            const auto result = run(sql);
            UNIT_ASSERT_C(result.IsSuccess(), sql << "\n" << result.GetIssues().ToString());
            return FormatResultSetYson(result.GetResultSet(0));
        };
        const auto write = [&](const TString& values) {
            const auto result = run("UPSERT INTO `" + path + "` (ts, id, v) VALUES " + values + ";");
            UNIT_ASSERT_C(result.IsSuccess(), values << ": " << result.GetIssues().ToString());
        };
        const auto rowsByTier = [&]() {
            const auto result = run("SELECT TierName, SUM(Rows) AS Rows FROM `" + path +
                                    "/.sys/primary_index_portion_stats` WHERE Activity = 1 GROUP BY TierName;");
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            std::map<TString, ui64> rows;
            TResultSetParser parser(result.GetResultSet(0));
            while (parser.TryNextRow()) {
                rows[TString(*parser.ColumnParser("TierName").GetOptionalUtf8())] = *parser.ColumnParser("Rows").GetOptionalUint64();
            }
            return rows;
        };
        const auto describe = [](const std::map<TString, ui64>& rows) {
            TStringBuilder text;
            for (const auto& [tier, count] : rows) {
                text << tier << ": " << count << " rows; ";
            }
            return text;
        };

        {
            const auto result = client.ExecuteQuery("CREATE TABLE `" + path + "` (ts Timestamp, id Uint64 NOT NULL, v Int32, PRIMARY KEY (ts, id)) "
                                                    "PARTITION BY HASH(id) WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);",
                                          TTxControl::NoTx())
                                    .GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        const TString old = TimestampLiteral(TInstant::Now() - TDuration::Days(365));
        const TString fresh = TimestampLiteral(TInstant::Now());
        // four portions: old rows, rows without a timestamp, a fresh row with one that has no timestamp, an old row
        // with one that has no timestamp
        write("(" + old + ", 1, 1), (" + old + ", 2, 2)");
        write("(NULL, 3, 3), (NULL, 4, 4)");
        write("(" + fresh + ", 5, 5), (NULL, 6, 6)");
        write("(" + old + ", 7, 7), (NULL, 8, 8)");
        const TString allRows = "[[%false;1u;[1]];[%false;2u;[2]];[%true;3u;[3]];[%true;4u;[4]];[%false;5u;[5]];[%true;6u;[6]];[%false;7u;[7]];"
                                "[%true;8u;[8]]]";
        const TString selectAll = "SELECT ts IS NULL, id, v FROM $T ORDER BY id;";
        CompareYson(allRows, select(selectAll));
        UNIT_ASSERT_C(rowsByTier() == (std::map<TString, ui64>{ { defaultTier, 8 } }), describe(rowsByTier()));

        // rows go to the tier ten days after their timestamp
        helper.CreateTier("tier1");
        helper.SetTiering(path, tierPath, "ts");
        const std::map<TString, ui64> evicted = { { tierPath, 4 }, { defaultTier, 4 } };
        const TInstant deadline = TInstant::Now() + TDuration::Seconds(90);
        while (rowsByTier() != evicted && TInstant::Now() < deadline) {
            Sleep(TDuration::Seconds(1));
        }
        UNIT_ASSERT_C(rowsByTier() == evicted, describe(rowsByTier()));

        const auto check = [&](const TString& stage) {
            CompareYson(allRows, select(selectAll), stage);
            CompareYson("[[3u];[4u];[6u];[8u]]", select("SELECT id FROM $T WHERE ts IS NULL ORDER BY id;"), stage);
            CompareYson("[[1u];[2u];[7u]]", select("SELECT id FROM $T WHERE ts < CurrentUtcTimestamp() - Interval(\"P30D\") ORDER BY id;"), stage);
            CompareYson("[[5u]]", select("SELECT id FROM $T WHERE ts >= CurrentUtcTimestamp() - Interval(\"P30D\") ORDER BY id;"), stage);
            // the rows without a timestamp go first, from the tier and from the shard alike
            CompareYson("[[3u];[4u];[6u];[8u];[1u]]", select("SELECT id FROM $T ORDER BY ts, id LIMIT 5;"), stage);
            CompareYson("[[5u];[7u];[2u]]", select("SELECT id FROM $T ORDER BY ts DESC, id DESC LIMIT 3;"), stage);
            CompareYson("[[8u;4u]]", select("SELECT COUNT(*), COUNT(ts) FROM $T;"), stage);
        };
        check("after the eviction");

        // the next rounds and a restart leave the portions where they are
        controller->WaitActualization(TDuration::Seconds(5));
        UNIT_ASSERT_C(rowsByTier() == evicted, describe(rowsByTier()));
        helper.RebootTablets(path);
        {
            const TInstant restartDeadline = TInstant::Now() + TDuration::Seconds(60);
            while (!run("SELECT COUNT(*) FROM `" + path + "`;").IsSuccess()) {
                UNIT_ASSERT_C(TInstant::Now() < restartDeadline, "the table does not answer after the restart");
                Sleep(TDuration::MilliSeconds(500));
            }
        }
        controller->WaitActualization(TDuration::Seconds(5));
        UNIT_ASSERT_C(rowsByTier() == evicted, describe(rowsByTier()));
        check("after the restart");

        // a new version of a row that was evicted with its NULL timestamp, and the delete of another one
        write("(NULL, 8, 80)");
        {
            const auto result = run("DELETE FROM `" + path + "` WHERE ts = " + old + " AND id = 1;");
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        CompareYson("[[%false;2u;[2]];[%true;3u;[3]];[%true;4u;[4]];[%false;5u;[5]];[%true;6u;[6]];[%false;7u;[7]];[%true;8u;[80]]]",
            select(selectAll));
    }
}

}   // namespace NKikimr::NKqp::NNullablePk
