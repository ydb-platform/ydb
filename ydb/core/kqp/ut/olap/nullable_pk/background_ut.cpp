#include "dataset.h"

#include <ydb/core/tx/columnshard/splitter/settings.h>

#include <library/cpp/json/json_reader.h>

namespace NKikimr::NKqp::NNullablePk {

using namespace NYdb;
using namespace NYdb::NQuery;

namespace {

// UPSERT of the rows with the positions [from, to). Position i gives the key (NULL, i) when i % 5 is 0, (i, NULL)
// when it is 1 and (i % 37, i) otherwise, so the keys of one statement are all different and a fifth of the rows has
// NULL in each key column. v tells the position and the version apart.
TString UpsertPositions(const ui32 from, const ui32 to, const ui32 version) {
    return TStringBuilder() << "$rows = ListMap(ListFromRange(" << from << "l, " << to << "l), ($i) -> { RETURN AsStruct("
                            << "IF($i % 5l = 0l, Nothing(Int64?), IF($i % 5l = 1l, Just($i), Just(Unwrap($i % 37l)))) AS a, "
                            << "IF($i % 5l = 1l, Nothing(Int64?), Just($i)) AS b, "
                            << "CAST($i + " << version * 100000 << "l AS Int32) AS v); });\n"
                            << "UPSERT INTO $T (a, b, v) SELECT a, b, v FROM AS_TABLE($rows);";
}

const std::vector<TString> ManyRowsQueries = {
    "SELECT a, b, v FROM $T ORDER BY a, b;",
    "SELECT a, b, v FROM $T ORDER BY a DESC, b DESC LIMIT 100;",
    "SELECT a, b, v FROM $T ORDER BY a, b LIMIT 100 OFFSET 400;",
    "SELECT COUNT(*), COUNT(a), COUNT(b), SUM(v), MIN(a), MAX(a), MIN(b), MAX(b) FROM $T;",
    "SELECT a, COUNT(*) AS c, SUM(v) AS s FROM $T GROUP BY a ORDER BY a;",
    "SELECT b, v FROM $T WHERE a IS NULL ORDER BY b;",
    "SELECT b, v FROM $T WHERE a IS NULL ORDER BY b DESC LIMIT 50;",
    "SELECT a, v FROM $T WHERE b IS NULL ORDER BY a;",
    "SELECT b, v FROM $T WHERE a IS NULL AND b BETWEEN 500 AND 700 ORDER BY b;",
    "SELECT a, v FROM $T WHERE b IS NULL AND a > 1000 ORDER BY a LIMIT 20;",
    "SELECT b, v FROM $T WHERE a = 5 ORDER BY b;",
    "SELECT a, b, v FROM $T WHERE a IS NULL OR (a = 7 AND b > 1500) OR (a >= 2001 AND b IS NULL) ORDER BY a, b;",
    "SELECT COUNT(*) FROM $T WHERE v >= 1000000;",
};

struct TPortion {
    ui64 Rows = 0;
    TString KeyMin;
    TString KeyMax;
};

std::vector<TPortion> ReadPortions(TTwinTables& test, const TString& path) {
    const auto result = test.Run("SELECT Rows, Details FROM `" + path + "/.sys/primary_index_portion_stats` WHERE Activity = 1 ORDER BY PortionId;");
    UNIT_ASSERT_C(result.IsSuccess(), path << ": " << result.GetIssues().ToString());
    std::vector<TPortion> portions;
    TResultSetParser parser(result.GetResultSet(0));
    while (parser.TryNextRow()) {
        NJson::TJsonValue details;
        const TString text(*parser.ColumnParser("Details").GetOptionalUtf8());
        UNIT_ASSERT_C(NJson::ReadJsonTree(text, &details), text);
        UNIT_ASSERT_C(details.Has("primary_key_min") && details.Has("primary_key_max"), text);
        portions.push_back({ *parser.ColumnParser("Rows").GetOptionalUint64(), details["primary_key_min"].GetStringRobust(),
            details["primary_key_max"].GetStringRobust() });
    }
    return portions;
}

// Lets the background compaction finish at least `rounds` merges and stops it. With the small output portions of
// CompactionOfManyPortions the planner never runs out of work, so the test cannot wait for the compaction to end.
void RunCompactionRounds(TTwinTables& test, const i64 rounds) {
    auto& controller = test.GetController();
    const i64 before = controller.GetCompactionFinishedCounter().Val();
    controller.EnableBackground(NYDBTest::ICSController::EBackground::Compaction);
    const TInstant deadline = TInstant::Now() + TDuration::Seconds(60);
    while (controller.GetCompactionFinishedCounter().Val() < before + rounds && TInstant::Now() < deadline) {
        Sleep(TDuration::MilliSeconds(50));
    }
    controller.DisableBackground(NYDBTest::ICSController::EBackground::Compaction);
    UNIT_ASSERT_GE(controller.GetCompactionFinishedCounter().Val(), before + rounds);

    // the merges that are on their way finish: nothing starts and nothing finishes for two seconds
    const TInstant quietDeadline = TInstant::Now() + TDuration::Seconds(60);
    TInstant lastChange = TInstant::Now();
    i64 started = controller.GetCompactionStartedCounter().Val();
    i64 finished = controller.GetCompactionFinishedCounter().Val();
    while (TInstant::Now() - lastChange < TDuration::Seconds(2)) {
        UNIT_ASSERT_C(TInstant::Now() < quietDeadline, "compaction does not stop");
        Sleep(TDuration::MilliSeconds(100));
        const i64 startedNow = controller.GetCompactionStartedCounter().Val();
        const i64 finishedNow = controller.GetCompactionFinishedCounter().Val();
        if (startedNow != started || finishedNow != finished) {
            started = startedNow;
            finished = finishedNow;
            lastChange = TInstant::Now();
        }
    }
}

TString TimestampLiteral(const TInstant instant) {
    return TStringBuilder() << "CAST(" << instant.MicroSeconds() << "ul AS Timestamp)";
}

// A column table with TTL of one second on the nullable key column `ts`. TTL does not run until WaitTtlLeaves, and
// compaction does not run at all, so every write stays a portion of its own.
class TTtlTable {
private:
    TTwinTables& Test;
    const TString Path = "/Root/ttl";

public:
    const TString Expired = TimestampLiteral(TInstant::Now() - TDuration::Hours(1));
    const TString Fresh = TimestampLiteral(TInstant::Now() + TDuration::Days(10));

    TTtlTable(TTwinTables& test, const bool firstKeyColumn)
        : Test(test)
    {
        auto& controller = Test.GetController();
        controller.SetOverrideLagForCompactionBeforeTierings(TDuration::Seconds(1));
        controller.DisableBackground(NYDBTest::ICSController::EBackground::TTL);
        Test.Ddl(TStringBuilder() << "CREATE TABLE `" << Path << "` (ts Timestamp, id Uint64 NOT NULL, v Int32, PRIMARY KEY ("
                                  << (firstKeyColumn ? "ts, id" : "id, ts") << ")) PARTITION BY HASH(id) "
                                  << "WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);");
        if (!firstKeyColumn) {
            // TTL takes the newest timestamp of a portion from its key bounds when the column is the first one of
            // the key, and from a min_max index otherwise. A written portion gets the index data only with this
            // option and only from REPLACE, otherwise it has none until compaction rebuilds it, and TTL skips it.
            Test.Ddl("ALTER TABLE `" + Path + "` ADD INDEX idx_ts LOCAL USING min_max ON (ts);");
            Test.Ddl("ALTER OBJECT `" + Path + "` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `INSERT_OPTIONS.BUILD_INDEXES_ENABLED`=`true`);");
        }
        Test.Ddl("ALTER TABLE `" + Path + "` SET TTL Interval(\"PT1S\") ON ts;");
    }

    void Write(const TString& values) {
        const auto result = Test.Run("REPLACE INTO `" + Path + "` (ts, id, v) VALUES " + values + ";");
        UNIT_ASSERT_C(result.IsSuccess(), values << ": " << result.GetIssues().ToString());
    }

    TString Select(const TString& what, const TString& condition = "true") {
        return Test.Select("SELECT " + what + " FROM `" + Path + "` WHERE " + condition + " ORDER BY id;");
    }

    ui64 CountPortions() {
        return Test.CountPortions(Path);
    }

    // Lets TTL run until the rows with exactly these ids are left, and checks that they stay.
    void WaitTtlLeaves(const TString& ids) {
        auto& controller = Test.GetController();
        controller.EnableBackground(NYDBTest::ICSController::EBackground::TTL);
        const TString left = ReformatYson(ids);
        const TInstant deadline = TInstant::Now() + TDuration::Seconds(90);
        while (Select("id") != left && TInstant::Now() < deadline) {
            Sleep(TDuration::Seconds(1));
        }
        CompareYson(left, Select("id"), "the rows left by TTL");
        // TTL has more rounds to run
        controller.WaitTtl(TDuration::Seconds(5));
        CompareYson(left, Select("id"), "the rows left by the next rounds of TTL");

        // the same after the portion metadata is loaded again
        TTwins twins;
        twins.Column = { Path };
        Test.Reboot(twins);
        controller.WaitTtl(TDuration::Seconds(5));
        CompareYson(left, Select("id"), "the rows left by TTL after the restart");
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(KqpOlapNullablePkBackground) {
    // A few thousand row versions in portions that intersect, a fifth of them with NULL in each key column. Compaction
    // has to merge the versions and cut its output into portions at keys with NULL cells.
    Y_UNIT_TEST(CompactionOfManyPortions) {
        TTwinTables test;
        // small output portions, so that their bounds fall among the NULL keys too
        test.GetController().SetOverrideBlobSplitSettings(
            NOlap::NSplitter::TSplitSettings::BuildForTests().SetMaxPortionSize(4096).SetMinRecordsCount(64));
        const TTwins twins = CreateKeyValue(test, { 1, 4 }, "a, b");

        test.Write(twins, "UPSERT INTO $T (a, b, v) VALUES (NULL, NULL, -1);");
        // every position is written by three statements, the last of them wins
        for (ui32 batch = 0; batch < 20; ++batch) {
            test.Write(twins, UpsertPositions(batch * 100, batch * 100 + 300, batch));
        }
        test.CheckSame(twins, ManyRowsQueries, "", "separate portions");
        test.Expect(twins, "SELECT COUNT(*), COUNT(a), COUNT(b) FROM $T;", "[[2201u;1760u;1760u]]");

        for (const TString& path : twins.Column) {
            UNIT_ASSERT_GE_C(test.CountPortions(path), 20u, path);
        }
        // every merge writes several portions, and the next merges take them again
        RunCompactionRounds(test, 20);
        {
            const std::vector<TPortion> portions = ReadPortions(test, twins.Column.front());
            ui32 startAtNullPrefix = 0;
            for (const TPortion& portion : portions) {
                startAtNullPrefix += portion.KeyMin.StartsWith("NULL,");
            }
            UNIT_ASSERT_GT_C(portions.size(), 2u, "the output of the compaction is not cut into portions");
            UNIT_ASSERT_GE_C(startAtNullPrefix, 2u, "no bound between the portions falls among the keys with NULL");
        }
        test.CheckSame(twins, ManyRowsQueries, "", "after compaction");
        for (const TString mode : { "PRAGMA Kikimr.OptEnableOlapSortedRead = \"true\";\n", "PRAGMA Kikimr.OptEnableOlapPushdown = \"false\";\n" }) {
            test.CheckSame(twins, ManyRowsQueries, mode, "after compaction");
        }

        // deletes and new versions over the compacted portions, then one more compaction
        test.Write(twins, "DELETE FROM $T WHERE a IS NULL AND b % 3 = 0;");
        test.Write(twins, "DELETE FROM $T WHERE b IS NULL AND a % 4 = 1;");
        test.Write(twins, UpsertPositions(950, 1250, 50));
        test.Write(twins, "UPDATE $T SET v = -v WHERE a IS NULL AND b > 2000;");
        test.CheckSame(twins, ManyRowsQueries, "", "deletes over compacted portions");
        RunCompactionRounds(test, 20);
        test.CheckSame(twins, ManyRowsQueries, "", "after the second compaction");
        test.Reboot(twins);
        test.CheckSame(twins, ManyRowsQueries, "", "after restart");
    }

    // The key bounds of a portion are shown by the portion statistics view, also when their cells are NULL.
    Y_UNIT_TEST(PortionStats) {
        TTwinTables test;
        const TTwins twins = CreateKeyValue(test, { 1 });
        const TString path = twins.Column.front();
        test.Write(twins, "UPSERT INTO $T (a, b, v) VALUES (NULL, NULL, 1), (NULL, 5, 2);");
        test.Write(twins, "UPSERT INTO $T (a, b, v) VALUES (NULL, 7, 3), (1, NULL, 4), (2, 2, 5);");
        test.Write(twins, "UPSERT INTO $T (a, b, v) VALUES (3, NULL, 6);");

        const auto check = [&](const TString& stage) {
            const std::vector<TPortion> portions = ReadPortions(test, path);
            UNIT_ASSERT_VALUES_EQUAL_C(portions.size(), 3u, stage);
            const std::vector<ui64> rows = { 2, 3, 1 };
            for (size_t i = 0; i < portions.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL_C(portions[i].Rows, rows[i], stage);
                UNIT_ASSERT_C(portions[i].KeyMin && portions[i].KeyMax, stage);
                Cerr << stage << ": portion " << i << " from " << portions[i].KeyMin << " to " << portions[i].KeyMax << Endl;
            }
            // a portion with one row starts and ends at the same key, the others do not
            UNIT_ASSERT_VALUES_EQUAL_C(portions[2].KeyMin, portions[2].KeyMax, stage);
            UNIT_ASSERT_VALUES_UNEQUAL_C(portions[0].KeyMin, portions[0].KeyMax, stage);
            UNIT_ASSERT_VALUES_UNEQUAL_C(portions[1].KeyMin, portions[1].KeyMax, stage);
            // (NULL, NULL) and (NULL, 5) differ in the second cell only
            UNIT_ASSERT_VALUES_UNEQUAL_C(portions[0].KeyMin, portions[1].KeyMin, stage);
        };
        check("written");
        test.Reboot(twins);
        check("after restart");
    }

    // A row whose TTL column is NULL has no age and never expires, as in a row table.
    Y_UNIT_TEST_TWIN(TtlKeepsRowsWithNullTimestamp, FirstKeyColumn) {
        TTwinTables test;
        TTtlTable table(test, FirstKeyColumn);
        table.Write("(" + table.Expired + ", 1, 1), (" + table.Expired + ", 2, 2)");
        table.Write("(NULL, 3, 3), (NULL, 4, 4)");
        table.Write("(" + table.Fresh + ", 5, 5), (" + table.Fresh + ", 6, 6)");
        table.Write("(NULL, 7, 7), (" + table.Fresh + ", 8, 8)");
        UNIT_ASSERT_VALUES_EQUAL(table.CountPortions(), 4u);
        CompareYson("[[1u];[2u];[3u];[4u];[5u];[6u];[7u];[8u]]", table.Select("id"));

        table.WaitTtlLeaves("[[3u];[4u];[5u];[6u];[7u];[8u]]");
        CompareYson("[[3u;[3]];[4u;[4]];[7u;[7]]]", table.Select("id, v", "ts IS NULL"));
        CompareYson("[[5u];[6u];[8u]]", table.Select("id", "ts IS NOT NULL"));
    }

    // TTL removes whole portions: a portion goes once its newest timestamp has expired, and the rows without a
    // timestamp that are stored in it go with it. A row table keeps such rows. This is a known limitation, the test
    // shows that it is still there: when TTL learns to keep those rows, id 2 has to be among the rows that are left.
    Y_UNIT_TEST_TWIN(TtlRemovesNullTimestampStoredWithExpiredRows, FirstKeyColumn) {
        TTwinTables test;
        TTtlTable table(test, FirstKeyColumn);
        table.Write("(" + table.Expired + ", 1, 1), (NULL, 2, 2)");
        table.Write("(NULL, 3, 3)");
        UNIT_ASSERT_VALUES_EQUAL(table.CountPortions(), 2u);
        CompareYson("[[1u];[2u];[3u]]", table.Select("id"));

        table.WaitTtlLeaves("[[3u]]");
    }
}

}   // namespace NKikimr::NKqp::NNullablePk
