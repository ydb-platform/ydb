#include "dataset.h"

#include <ydb/core/base/counters.h>

#include <library/cpp/yson/node/node_io.h>

#include <set>

namespace NKikimr::NKqp::NNullablePk {

using namespace NYdb;
using namespace NYdb::NQuery;

namespace {

i64 GetScanCounter(TKikimrRunner& kikimr, const TString& name) {
    auto* runtime = kikimr.GetTestServer().GetRuntime();
    return GetServiceCounters(runtime->GetAppData().Counters, "tablets")
        ->GetSubgroup("subsystem", "columnshard")
        ->GetSubgroup("module_id", "Scan")
        ->GetCounter(name, true)
        ->Val();
}

// Bumped once per portion the scan starts to read.
i64 GetStartedSources(TKikimrRunner& kikimr) {
    return GetScanCounter(kikimr, "Deriviative/StartedSource/Nonconflicting/Count");
}

// The same for portions of transactions that have not committed.
i64 GetConflictingSources(TKikimrRunner& kikimr) {
    return GetScanCounter(kikimr, "Deriviative/StartedSource/Conflicting/Count");
}

// The newest version of a row has to be chosen before the filter is applied. Otherwise an older version that passes
// the filter comes back in place of a newer one that does not, or of a deleted row.
void CheckVersionBeforeFilter(const TString& reader) {
    TTwinTables test(TOptions{ .Reader = reader });
    const TTwins twins = test.Create("ver", "a Int64, b Int64, level Int32, PRIMARY KEY (a, b)", "a", { 1, 4 });
    test.Write(twins, "UPSERT INTO $T (a, b, level) VALUES (NULL, 1, 2), (NULL, 2, 2), (NULL, 3, 2), (1, NULL, 2), (1, 1, 2);");
    test.Write(twins, "UPSERT INTO $T (a, b, level) VALUES (NULL, 1, 0), (1, NULL, 0);");
    test.Write(twins, "DELETE FROM $T WHERE a IS NULL AND b = 3;");

    const std::vector<TString> modes = {
        "",
        "PRAGMA Kikimr.OptEnableOlapPushdown = \"false\";\n",
        "PRAGMA Kikimr.OptEnableOlapSortedRead = \"true\";\n",
        "PRAGMA Kikimr.OptEnableOlapPushdownAggregate = \"true\";\n",
    };
    const auto check = [&]() {
        for (const TString& mode : modes) {
            // of the five rows written first only (NULL, 2) and (1, 1) are still at level 2
            test.Expect(twins, "SELECT a, b FROM $T WHERE level = 2 ORDER BY a, b;", "[[#;[2]];[[1];[1]]]", mode);
            test.Expect(twins, "SELECT b FROM $T WHERE level = 2 ORDER BY a, b LIMIT 1;", "[[[2]]]", mode);
            test.Expect(twins, "SELECT b FROM $T WHERE level = 2 ORDER BY a DESC, b DESC LIMIT 1;", "[[[1]]]", mode);
            // no key column is selected
            test.Expect(twins, "SELECT level FROM $T WHERE level = 2;", "[[[2]];[[2]]]", mode);
            test.Expect(twins, "SELECT COUNT(*) FROM $T WHERE level = 2;", "[[2u]]", mode);
            test.Expect(twins, "SELECT COUNT(*), SUM(level) FROM $T;", "[[4u;[4]]]", mode);
            test.Expect(twins, "SELECT level, COUNT(*) AS c FROM $T GROUP BY level ORDER BY level;", "[[[0];2u];[[2];2u]]", mode);
            test.Expect(twins, "SELECT a, b, level FROM $T WHERE a IS NULL ORDER BY a, b;", "[[#;[1];[0]];[#;[2];[2]]]", mode);
        }
    };
    check();
    // the versions are in one portion now
    test.Compact(twins);
    check();
}

// Twelve rows, one portion each, written out of key order. In key order: five keys under the NULL prefix first.
const std::vector<std::pair<TString, TString>> LimitKeys = {
    { "NULL", "NULL" }, { "NULL", "0" }, { "NULL", "1" }, { "NULL", "2" }, { "NULL", "3" }, { "0", "NULL" },
    { "0", "0" }, { "0", "1" }, { "1", "NULL" }, { "1", "0" }, { "2", "NULL" }, { "2", "2" },
};

TString LimitRow(const ui32 index) {
    const auto cell = [](const TString& value) {
        return value == "NULL" ? TString("#") : "[" + value + "]";
    };
    return TStringBuilder() << "[" << cell(LimitKeys[index].first) << ";" << cell(LimitKeys[index].second) << ";[" << index * 10 << "]]";
}

// The rows with the given positions in key order, as `SELECT a, b, vn` returns them.
TString LimitRows(const std::vector<ui32>& indexes) {
    TStringBuilder rows;
    rows << "[";
    for (const ui32 index : indexes) {
        rows << LimitRow(index) << ";";
    }
    rows << "]";
    return rows;
}

const std::vector<ui32> LimitWriteOrder = { 5, 0, 9, 2, 11, 7, 1, 4, 10, 3, 8, 6 };

TTwins PrepareLimitTable(TTwinTables& test) {
    const TTwins twins = test.Create("lim", "a Int64, b Int64, vn Int32, PRIMARY KEY (a, b)", "a", { 1 });
    for (const ui32 index : LimitWriteOrder) {
        test.Write(twins, TStringBuilder() << "INSERT INTO $T (a, b, vn) VALUES (" << LimitKeys[index].first << ", "
                                           << LimitKeys[index].second << ", " << index * 10 << ");");
    }
    // with fewer portions the counters below prove nothing
    UNIT_ASSERT_VALUES_EQUAL(test.CountPortions(twins.Column.front()), LimitKeys.size());
    return twins;
}

// The same portions with -100 in place of every NULL, in NOT NULL key columns: the key order is the same, so this
// table shows how many portions a scan has to read when no key cell is NULL.
TString PrepareLimitControlTable(TTwinTables& test) {
    const TString path = "/Root/lim_control";
    test.Ddl("CREATE TABLE `" + path + "` (a Int64 NOT NULL, b Int64 NOT NULL, vn Int32, PRIMARY KEY (a, b)) PARTITION BY HASH(a) "
             "WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);");
    const auto cell = [](const TString& value) {
        return value == "NULL" ? TString("-100") : value;
    };
    for (const ui32 index : LimitWriteOrder) {
        const auto result = test.Run(TStringBuilder() << "INSERT INTO `" << path << "` (a, b, vn) VALUES (" << cell(LimitKeys[index].first)
                                                      << ", " << cell(LimitKeys[index].second) << ", " << index * 10 << ");");
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }
    UNIT_ASSERT_VALUES_EQUAL(test.CountPortions(path), LimitKeys.size());
    return path;
}

// A condition on the key goes to the shard as key ranges, and the shard reads only the portions whose key bounds
// intersect them. With one row a portion, the number of portions a scan starts tells whether a range with NULL cells
// in its bounds selects its rows and nothing else.
void CheckPortionsSelectedByRange(const TString& reader) {
    TTwinTables test(TOptions{ .Reader = reader });
    const TTwins twins = PrepareLimitTable(test);
    const TString path = twins.Column.front();
    const TString control = PrepareLimitControlTable(test);

    struct TCase {
        TString Condition;
        // the same condition for the control table, where -100 stands for NULL
        TString ControlCondition;
        // positions of the selected rows in LimitKeys
        std::vector<ui32> Rows;
    };
    const std::vector<TCase> cases = {
        { "a IS NULL", "a = -100", { 0, 1, 2, 3, 4 } },
        { "a IS NULL AND b IS NULL", "a = -100 AND b = -100", { 0 } },
        { "a IS NULL AND b = 1", "a = -100 AND b = 1", { 2 } },
        { "a IS NULL AND b >= 2", "a = -100 AND b >= 2", { 3, 4 } },
        { "a = 0 AND b IS NULL", "a = 0 AND b = -100", { 5 } },
        { "a = 1", "a = 1", { 8, 9 } },
        { "a IS NULL OR a = 2", "a = -100 OR a = 2", { 0, 1, 2, 3, 4, 10, 11 } },
        { "(a IS NULL AND b = 3) OR (a = 1 AND b IS NULL)", "(a = -100 AND b = 3) OR (a = 1 AND b = -100)", { 4, 8 } },
    };
    const auto startedSources = [&](const TString& table, const TString& condition, const TString& expectedRows) {
        const i64 before = GetStartedSources(test.GetKikimr());
        const TString rows = test.Select("SELECT a, b, vn FROM `" + table + "` WHERE " + condition + " ORDER BY a, b;");
        if (expectedRows) {
            CompareYson(expectedRows, rows, condition);
        }
        return GetStartedSources(test.GetKikimr()) - before;
    };
    for (const TCase& testCase : cases) {
        const i64 sources = startedSources(path, testCase.Condition, LimitRows(testCase.Rows));
        UNIT_ASSERT_VALUES_EQUAL_C(sources, startedSources(control, testCase.ControlCondition, {}), testCase.Condition);
        if (reader != "PLAIN") {
            UNIT_ASSERT_VALUES_EQUAL_C(sources, static_cast<i64>(testCase.Rows.size()), testCase.Condition);
        }
    }
}

// ORDER BY the key with a LIMIT reads the portions in key order and stops as soon as it has the rows. The key bounds
// of the portions here have NULL cells; if they were compared wrongly, the scan would return other rows or would have
// to read more portions than the limit needs.
void CheckSortedLimit(const TString& reader) {
    // one portion in flight, so that the number of started portions is exact
    TTwinTables test(TOptions{ .Reader = reader, .LimitSortedStartInFlight = 1 });
    const TTwins twins = PrepareLimitTable(test);
    const TString path = twins.Column.front();
    const TString control = PrepareLimitControlTable(test);

    // The number of portions the query starts to read.
    const auto startedSources = [&](const TString& table, const TString& order, const ui32 limit, const TString& expectedRows) {
        const i64 before = GetStartedSources(test.GetKikimr());
        const TString rows = test.Select(TStringBuilder() << "SELECT a, b, vn FROM `" << table << "` ORDER BY " << order << " LIMIT " << limit << ";");
        if (expectedRows) {
            CompareYson(expectedRows, rows, TStringBuilder() << order << ", limit " << limit);
        }
        return GetStartedSources(test.GetKikimr()) - before;
    };
    for (const ui32 limit : { 1, 3, 5, 6, 9, 12 }) {
        std::vector<ui32> ascending;
        std::vector<ui32> descending;
        for (ui32 i = 0; i < limit; ++i) {
            ascending.push_back(i);
            descending.push_back(static_cast<ui32>(LimitKeys.size()) - 1 - i);
        }
        const i64 ascendingSources = startedSources(path, "a, b", limit, LimitRows(ascending));
        UNIT_ASSERT_VALUES_EQUAL_C(ascendingSources, startedSources(control, "a, b", limit, {}), "ascending, limit " << limit);
        const i64 descendingSources = startedSources(path, "a DESC, b DESC", limit, LimitRows(descending));
        UNIT_ASSERT_VALUES_EQUAL_C(descendingSources, startedSources(control, "a DESC, b DESC", limit, {}), "descending, limit " << limit);
        if (reader != "PLAIN") {
            // one row a portion: exactly as many portions as rows
            UNIT_ASSERT_VALUES_EQUAL_C(ascendingSources, static_cast<i64>(limit), "ascending, limit " << limit);
        }
    }

    // the same through the row table, with filters, with a part of the key selected and with more portions in flight
    std::vector<TString> queries;
    for (const ui32 limit : { 1, 2, 4, 5, 6, 7, 11, 12, 13 }) {
        for (const TString order : { "a, b", "a DESC, b DESC" }) {
            queries.push_back(TStringBuilder() << "SELECT a, b, vn FROM $T ORDER BY " << order << " LIMIT " << limit << ";");
            queries.push_back(TStringBuilder() << "SELECT a, b, vn FROM $T WHERE vn >= 30 AND vn != 60 ORDER BY " << order << " LIMIT " << limit << ";");
            queries.push_back(TStringBuilder() << "SELECT a, b, vn FROM $T WHERE b IS NULL ORDER BY " << order << " LIMIT " << limit << ";");
            queries.push_back(TStringBuilder() << "SELECT vn FROM $T WHERE vn % 20 = 0 ORDER BY " << order << " LIMIT " << limit << ";");
        }
        queries.push_back(TStringBuilder() << "SELECT a FROM $T ORDER BY a LIMIT " << limit << ";");
        queries.push_back(TStringBuilder() << "SELECT a FROM $T ORDER BY a DESC LIMIT " << limit << ";");
        queries.push_back(TStringBuilder() << "SELECT a FROM $T WHERE vn > 20 ORDER BY a LIMIT " << limit << ";");
    }
    test.CheckSame(twins, queries, "", "one portion in flight");
    test.CheckSame(twins, queries, "PRAGMA Kikimr.OptEnableOlapSortedRead = \"true\";\n", "sorted read");

    // new versions of two rows and a deleted row, in portions of their own
    test.Write(twins, "UPSERT INTO $T (a, b, vn) VALUES (NULL, 1, 21), (0, NULL, 51);");
    test.Write(twins, "DELETE FROM $T WHERE a IS NULL AND b = 0;");
    test.CheckSame(twins, queries, "", "with versions");
    test.Expect(twins, "SELECT a, b, vn FROM $T ORDER BY a, b LIMIT 3;", "[[#;#;[0]];[#;[1];[21]];[#;[2];[30]]]");

    test.Reboot(twins);
    test.CheckSame(twins, queries, "", "after restart");
    test.Compact(twins);
    test.CheckSame(twins, queries, "", "after compaction");
}

// A transaction that has not committed wrote new versions of every row, the NULL keys included. A scan reads such
// portions only to detect the conflict: they add no rows and do not use up the limit.
void CheckUncommittedPortions(const TString& reader) {
    TTwinTables test(TOptions{ .Reader = reader, .LimitSortedStartInFlight = 1 });
    const TTwins twins = PrepareLimitTable(test);
    const TString path = twins.Column.front();

    auto writer = test.GetClient().GetSession().GetValueSync().GetSession();
    auto readerSession = test.GetClient().GetSession().GetValueSync().GetSession();
    std::optional<TTransaction> tx;
    for (const auto& [a, b] : LimitKeys) {
        const auto control = tx ? TTxControl::Tx(*tx) : TTxControl::BeginTx(TTxSettings::SerializableRW());
        const auto written = writer.ExecuteQuery(
            TStringBuilder() << "UPSERT INTO `" << path << "` (a, b, vn) VALUES (" << a << ", " << b << ", -1);", control).GetValueSync();
        UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
        tx = written.GetTransaction();
    }

    const i64 startedBefore = GetStartedSources(test.GetKikimr());
    const i64 conflictingBefore = GetConflictingSources(test.GetKikimr());
    // a scan looks into uncommitted portions only when its transaction holds a lock, so the read is interactive
    const auto result = readerSession.ExecuteQuery(TStringBuilder() << "SELECT a, b, vn FROM `" << path << "` ORDER BY a, b LIMIT 7;",
                                         TTxControl::BeginTx(TTxSettings::SerializableRW()))
                            .GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    CompareYson(LimitRows({ 0, 1, 2, 3, 4, 5, 6 }), FormatResultSetYson(result.GetResultSet(0)));
    if (reader != "PLAIN") {
        UNIT_ASSERT_VALUES_EQUAL(GetConflictingSources(test.GetKikimr()) - conflictingBefore, static_cast<i64>(LimitKeys.size()));
        UNIT_ASSERT_VALUES_EQUAL(GetStartedSources(test.GetKikimr()) - startedBefore, 7);
    }

    const auto descending = readerSession.ExecuteQuery(
        TStringBuilder() << "SELECT a, b, vn FROM `" << path << "` WHERE b IS NULL ORDER BY a DESC, b DESC LIMIT 3;",
        TTxControl::BeginTx(TTxSettings::SerializableRW())).GetValueSync();
    UNIT_ASSERT_C(descending.IsSuccess(), descending.GetIssues().ToString());
    CompareYson(LimitRows({ 10, 8, 5 }), FormatResultSetYson(descending.GetResultSet(0)));
}

// The values of a one-column result of optional integers: "#" for NULL, "[5]" for 5.
std::vector<TString> DistinctValues(const TString& yson) {
    std::vector<TString> values;
    const NYT::TNode rows = NYT::NodeFromYsonString(yson);
    for (const auto& row : rows.AsList()) {
        const auto& cell = row.AsList().at(0);
        if (cell.IsEntity()) {
            values.emplace_back("#");
        } else {
            values.emplace_back(TStringBuilder() << "[" << cell.AsList().at(0).IntCast<i64>() << "]");
        }
    }
    return values;
}

// SELECT DISTINCT of a key column, pushed into the shards. All the NULLs are one value, wherever they are stored.
void CheckDistinct(const TString& reader) {
    TTwinTables test(TOptions{ .Reader = reader });
    // hashed by b, so that the rows with a NULL `a` are in several shards
    const TTwins twins = CreateKeyValue(test, { 1, 4 }, "b");
    FillKeyValue(test, twins);

    struct TCase {
        TString Column;
        TString Query;
        std::set<TString> Values;
    };
    const std::vector<TCase> cases = {
        { "a", "SELECT DISTINCT a FROM $T", { "#", "[-1]", "[0]", "[1]", "[2]", "[5]" } },
        { "b", "SELECT DISTINCT b FROM $T", { "#", "[0]", "[1]", "[5]" } },
        { "b", "SELECT DISTINCT b FROM $T WHERE a IS NULL", { "#", "[0]", "[1]", "[5]" } },
        { "a", "SELECT DISTINCT a FROM $T WHERE b IS NULL", { "#", "[-1]", "[0]", "[1]", "[2]" } },
        { "a", "SELECT DISTINCT a FROM $T WHERE a IS NULL", { "#" } },
        { "a", "SELECT DISTINCT a FROM $T WHERE v > 4", { "[-1]", "[0]", "[1]", "[2]", "[5]" } },
    };
    // DISTINCT with its limit is pushed to the shard for the SIMPLE and TRIVIAL readers only: PLAIN has no sync point
    // for it, so there the same queries take the usual path
    const bool pushdown = reader != "PLAIN";
    const auto check = [&](const TString& stage) {
        for (const TCase& testCase : cases) {
            for (const ui32 limit : { 0, 1, 3, 10 }) {
                TStringBuilder pragmas;
                if (pushdown) {
                    pragmas << "PRAGMA Kikimr.OptForceOlapPushdownDistinct = \"" << testCase.Column << "\";\n";
                }
                TString query = testCase.Query;
                if (limit) {
                    if (pushdown) {
                        pragmas << "PRAGMA Kikimr.OptForceOlapPushdownDistinctLimit = \"" << limit << "\";\n";
                    }
                    query += TStringBuilder() << " LIMIT " << limit;
                }
                for (const TString& path : twins.All()) {
                    const TString message = TStringBuilder() << stage << ", " << path << ": " << query;
                    const std::vector<TString> values =
                        DistinctValues(test.Select((path == twins.Row ? TString() : TString(pragmas)) + TTwinTables::For(query, path) + ";"));
                    const std::set<TString> unique(values.begin(), values.end());
                    UNIT_ASSERT_VALUES_EQUAL_C(unique.size(), values.size(), message << ": a value is repeated");
                    const size_t expected = limit ? Min<size_t>(limit, testCase.Values.size()) : testCase.Values.size();
                    UNIT_ASSERT_VALUES_EQUAL_C(values.size(), expected, message);
                    for (const TString& value : values) {
                        UNIT_ASSERT_C(testCase.Values.contains(value), message << ": unexpected value " << value);
                    }
                }
            }
        }
    };
    check("separate portions");

    if (reader == "SIMPLE") {
        // the limit is applied by the shard itself, in the sync point this test is about
        const i64 before = GetScanCounter(test.GetKikimr(), "Deriviative/DistinctLimit/SyncPoint/Invocations");
        test.Select(TStringBuilder() << "PRAGMA Kikimr.OptForceOlapPushdownDistinct = \"a\";\n"
                                     << "PRAGMA Kikimr.OptForceOlapPushdownDistinctLimit = \"10\";\n"
                                     << "SELECT DISTINCT a FROM `" << twins.Column.front() << "` LIMIT 10;");
        UNIT_ASSERT_GT(GetScanCounter(test.GetKikimr(), "Deriviative/DistinctLimit/SyncPoint/Invocations"), before);
    }

    test.Compact(twins);
    check("after compaction");
}

}   // namespace

Y_UNIT_TEST_SUITE(KqpOlapNullablePkReader) {
    Y_UNIT_TEST_FOR_READERS(VersionBeforeFilter, CheckVersionBeforeFilter)
    Y_UNIT_TEST_FOR_READERS(PortionsSelectedByRange, CheckPortionsSelectedByRange)
    Y_UNIT_TEST_FOR_READERS(SortedLimit, CheckSortedLimit)
    Y_UNIT_TEST_FOR_READERS(UncommittedPortions, CheckUncommittedPortions)
    Y_UNIT_TEST_FOR_READERS(Distinct, CheckDistinct)
}

}   // namespace NKikimr::NKqp::NNullablePk
