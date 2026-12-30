#include "dataset.h"

namespace NKikimr::NKqp::NNullablePk {

namespace {

// Conditions over the KeyValue rows: every form the range extractor turns into key ranges, and forms it cannot.
const std::vector<TString> Conditions = {
    // NULL tests on key columns: a prefix range, a point, a residual filter
    "a IS NULL",
    "a IS NOT NULL",
    "b IS NULL",
    "b IS NOT NULL",
    "a IS NULL AND b IS NULL",
    "a IS NULL AND b IS NOT NULL",
    "a IS NOT NULL AND b IS NULL",
    "a IS NULL OR b IS NULL",
    "a = 1 AND b IS NULL",
    "a IS NULL AND b = 5",
    "a IS NULL AND b > 0",
    "a IS NULL AND b >= 1 AND b < 5",
    "a IS NULL AND b BETWEEN 0 AND 1",
    "a IS NULL AND b IN (0, 5, 7)",
    // comparisons never select a NULL key
    "a < 1",
    "a <= 1",
    "a > 0",
    "a >= 0",
    "a = 1",
    "a != 1",
    "a BETWEEN 0 AND 1",
    "NOT (a > 0)",
    "a IN (0, 2)",
    "a IN (NULL, 1)",
    "a NOT IN (0, 2)",
    "a NOT IN (NULL, 1)",
    "a = NULL",
    "a != NULL",
    "a = 0 AND b < 5",
    "a = 0 AND b <= 0",
    "a >= 1 AND b IS NULL",
    // unions of ranges with NULL bounds: sorted, disjoint, each row once
    "a IS NULL OR a = 1",
    "a IS NULL OR (a = 1 AND b IS NULL) OR (a IS NULL AND b = 5)",
    "(a = 1 AND b IS NULL) OR (a = 2 AND b IS NULL)",
    "(a IS NULL AND b < 1) OR (a IS NULL AND b > 1)",
    "(a IS NULL AND b IS NULL) OR (a = 0 AND b = 0) OR a = 5",
    "(a IS NULL AND b = 1) OR (a = 1 AND b = 1) OR (a = -1 AND b IS NULL)",
    "a IS NULL OR a > 1",
    "a < 0 OR (a = 0 AND b IS NULL)",
    // tuples compare cell by cell, a NULL cell that takes part makes the result unknown
    "(a, b) > (1, 0)",
    "(a, b) >= (1, 5)",
    "(a, b) < (1, 5)",
    "(a, b) <= (0, 0)",
    "(a, b) > (Nothing(Int64?), 5)",
    "(a, b) IN ((0, 0), (1, 5), (7, 7))",
    "(a, b) IN ((Nothing(Int64?), Just(1l)), (Just(2l), Nothing(Int64?)), (Just(5l), Just(5l)))",
    // expressions over a key column
    "COALESCE(a, -100) = -100",
    "COALESCE(a, b) = 1",
    "IF(a IS NULL, b, a) = 1",
    "a IS NOT DISTINCT FROM NULL",
    "a IS DISTINCT FROM 1",
    "a IS NOT DISTINCT FROM b",
    "b IS DISTINCT FROM NULL",
    "a + 1 = 1",
    "a = b",
    "a < b",
    "a != b",
    // the other column
    "v >= 8",
    "v IN (1, 5, 13)",
    "a IS NULL AND v > 1",
    "a IS NULL OR v = 13",
    "b IS NULL AND v < 10",
};

// Conditions over the ThreeColumnKey rows.
const std::vector<TString> ThreeColumnKeyConditions = {
    // a NULL cell in the middle: a point, a prefix of two columns, a bound of a range
    "a = 1 AND b IS NULL AND c = 5",
    "a = 1 AND b IS NULL AND c IS NULL",
    "a = 1 AND b IS NULL",
    "a = 1 AND b IS NULL AND c IS NOT NULL",
    "a = 1 AND b IS NULL AND c > 5",
    "a = 1 AND b IS NULL AND c >= 5",
    "a = 1 AND b IS NULL AND c < 7",
    "a = 1 AND b IS NULL AND c BETWEEN 5 AND 7",
    "a = 1 AND b IS NULL AND c IN (5, 9)",
    "a IN (1, 2) AND b IS NULL AND c IS NULL",
    "a IN (1, 2) AND b IS NULL AND c > 5",
    "a >= 1 AND b IS NULL AND c = 5",
    // the middle cell is not NULL, its neighbours are
    "a = 1 AND b IS NOT NULL",
    "a = 1 AND b IS NOT NULL AND c IS NULL",
    "a = 1 AND b = 0 AND c IS NULL",
    "a = 1 AND b > 0",
    "a = 1 AND b < 5",
    "a = 1 AND b <= 0 AND c IS NULL",
    "a = 1 AND b IN (0, 5) AND c IS NULL",
    "a IS NULL AND b = 5 AND c IS NULL",
    "a IS NULL AND b = 0 AND c > 5",
    "a IS NULL AND b IS NOT NULL AND c IS NULL",
    // NULL cells from the start of the key
    "a IS NULL AND b IS NULL AND c IS NULL",
    "a IS NULL AND b IS NULL",
    "a IS NULL AND b IS NULL AND c >= 5",
    "a IS NULL AND b IS NULL AND c IS NOT NULL",
    // no key prefix: a residual filter
    "b IS NULL",
    "b IS NULL AND c = 5",
    "b IS NULL AND c IS NULL",
    "c IS NULL",
    "a IS NOT NULL AND b IS NULL AND c IS NOT NULL",
    // unions of ranges
    "(a = 1 AND b IS NULL AND c = 5) OR (a = 1 AND b IS NULL AND c IS NULL) OR (a = 2 AND b IS NULL)",
    "(a IS NULL AND b IS NULL AND c IS NULL) OR (a = 1 AND b IS NULL AND c IS NULL) OR (a = 2 AND b IS NULL AND c IS NULL)",
    "(a = 1 AND b IS NULL AND c < 7) OR (a = 1 AND b IS NULL AND c = 7)",
    "(a = 1 AND b IS NULL) OR (a = 1 AND b = 0 AND c IS NULL) OR a IS NULL",
    // tuples compare cell by cell, a NULL cell that takes part makes the result unknown
    "(a, b, c) > (1, 0, 5)",
    "(a, b, c) >= (1, 0, 5)",
    "(a, b, c) < (2, 0, 5)",
    "(a, b, c) > (1, Nothing(Int64?), 5)",
    "(a, b, c) IN ((Just(1l), Nothing(Int64?), Just(5l)), (Just(2l), Just(0l), Nothing(Int64?)), (Just(1l), Just(0l), Just(5l)))",
    "(a, b) = (1, 0)",
    // expressions over the key columns
    "a = 1 AND b IS NOT DISTINCT FROM NULL AND c IS NOT DISTINCT FROM 5",
    "a = 1 AND COALESCE(b, -1) = -1 AND c > 5",
    "b IS NOT DISTINCT FROM c",
    "a = c AND b IS NULL",
};

const std::vector<TString> ThreeColumnKeyCells[3] = {
    { "NULL", "1", "2" },
    { "NULL", "0", "5" },
    { "NULL", "5", "7" },
};

}   // namespace

TTwins CreateKeyValue(TTwinTables& test, const std::vector<ui32>& shardCounts, const TString& hashColumns) {
    return test.Create("kv", "a Int64, b Int64, v Int32, PRIMARY KEY (a, b)", hashColumns, shardCounts);
}

void FillKeyValue(TTwinTables& test, const TTwins& twins) {
    // older versions of three rows and three rows to delete
    test.Write(twins, "UPSERT INTO $T (a, b, v) VALUES (NULL, 1, -3), (1, NULL, -8), (NULL, NULL, -1), (NULL, 7, 99), (3, NULL, 98), (3, 3, 97);");
    test.Write(twins, "UPSERT INTO $T (a, b, v) VALUES (NULL, NULL, 1), (0, 0, 6), (1, 5, 10), (5, 5, 13);");
    test.Write(twins, "UPSERT INTO $T (a, b, v) VALUES (NULL, 1, 3), (0, NULL, 5), (2, NULL, 11);");
    test.Write(twins, "UPSERT INTO $T (a, b, v) VALUES (NULL, 5, 4), (-1, NULL, 14), (1, 1, 9);");
    test.Write(twins, "UPSERT INTO $T (a, b, v) VALUES (NULL, 0, 2), (0, 5, 7), (2, 0, 12);");
    test.Write(twins, "UPSERT INTO $T (a, b, v) VALUES (1, NULL, 8), (-1, 1, 15);");
    test.Write(twins, "DELETE FROM $T WHERE a IS NULL AND b = 7;");
    test.Write(twins, "DELETE FROM $T WHERE a = 3;");
    test.Expect(twins, "SELECT a, b, v FROM $T ORDER BY a, b;", KeyValueRows());
}

TString KeyValueRows() {
    return R"([
        [#;#;[1]];[#;[0];[2]];[#;[1];[3]];[#;[5];[4]];
        [[-1];#;[14]];[[-1];[1];[15]];
        [[0];#;[5]];[[0];[0];[6]];[[0];[5];[7]];
        [[1];#;[8]];[[1];[1];[9]];[[1];[5];[10]];
        [[2];#;[11]];[[2];[0];[12]];
        [[5];[5];[13]]
    ])";
}

std::vector<TString> KeyValueFilterQueries() {
    std::vector<TString> queries;
    for (const TString& condition : Conditions) {
        queries.push_back(TStringBuilder() << "SELECT a, b, v FROM $T WHERE " << condition << " ORDER BY a, b;");
    }
    // the same ranges read backwards and cut by a limit
    for (const TString condition : { "a IS NULL", "a IS NOT NULL", "a IS NULL OR a = 1", "b IS NULL", "a <= 1" }) {
        queries.push_back(TStringBuilder() << "SELECT a, b, v FROM $T WHERE " << condition << " ORDER BY a DESC, b DESC;");
        queries.push_back(TStringBuilder() << "SELECT a, b, v FROM $T WHERE " << condition << " ORDER BY a, b LIMIT 3;");
        queries.push_back(TStringBuilder() << "SELECT a, b, v FROM $T WHERE " << condition << " ORDER BY a DESC, b DESC LIMIT 3;");
        queries.push_back(TStringBuilder() << "SELECT COUNT(*) FROM $T WHERE " << condition << ";");
    }
    return queries;
}

TTwins CreateThreeColumnKey(TTwinTables& test, const std::vector<ui32>& shardCounts) {
    return test.Create("abc", "a Int64, b Int64, c Int64, v Int32, PRIMARY KEY (a, b, c)", "a, b, c", shardCounts);
}

void FillThreeColumnKey(TTwinTables& test, const TTwins& twins) {
    // older versions of four rows and three rows to delete
    test.Write(twins, "UPSERT INTO $T (a, b, c, v) VALUES (1, NULL, 5, -11), (1, NULL, NULL, -10), (NULL, NULL, NULL, -1), (2, 0, NULL, -22), "
                      "(1, NULL, 6, 99), (3, NULL, 3, 98), (NULL, NULL, 6, 97);");
    // every write takes each fourth key, so the portions of the writes intersect all along the key range
    const ui32 writes = 4;
    for (ui32 write = 0; write < writes; ++write) {
        TStringBuilder sql;
        sql << "UPSERT INTO $T (a, b, c, v) VALUES ";
        for (ui32 row = write; row < 27; row += writes) {
            sql << (row == write ? "" : ", ") << "(" << ThreeColumnKeyCells[0][row / 9] << ", " << ThreeColumnKeyCells[1][row / 3 % 3] << ", "
                << ThreeColumnKeyCells[2][row % 3] << ", " << row + 1 << ")";
        }
        test.Write(twins, sql << ";");
    }
    test.Write(twins, "DELETE FROM $T WHERE a = 1 AND b IS NULL AND c = 6;");
    test.Write(twins, "DELETE FROM $T WHERE a = 3;");
    test.Write(twins, "DELETE FROM $T WHERE a IS NULL AND b IS NULL AND c = 6;");

    TStringBuilder expected;
    expected << "[";
    for (ui32 v = 1; v <= 27; ++v) {
        expected << (v == 1 ? "" : ";") << "[[" << v << "]]";
    }
    test.Expect(twins, "SELECT v FROM $T ORDER BY a, b, c;", expected << "]");
}

std::vector<TString> ThreeColumnKeyQueries() {
    std::vector<TString> queries;
    for (const TString& condition : ThreeColumnKeyConditions) {
        queries.push_back(TStringBuilder() << "SELECT a, b, c, v FROM $T WHERE " << condition << " ORDER BY a, b, c;");
    }
    // the same ranges read backwards and cut by a limit
    for (const TString condition : { "a = 1 AND b IS NULL", "a = 1 AND b IS NOT NULL", "a IS NULL AND b IS NULL", "b IS NULL", "c IS NULL",
             "(a = 1 AND b IS NULL AND c = 5) OR (a = 1 AND b IS NULL AND c IS NULL) OR (a = 2 AND b IS NULL)" }) {
        queries.push_back(TStringBuilder() << "SELECT a, b, c, v FROM $T WHERE " << condition << " ORDER BY a DESC, b DESC, c DESC;");
        queries.push_back(TStringBuilder() << "SELECT a, b, c, v FROM $T WHERE " << condition << " ORDER BY a, b, c LIMIT 2;");
        queries.push_back(TStringBuilder() << "SELECT a, b, c, v FROM $T WHERE " << condition << " ORDER BY a DESC, b DESC, c DESC LIMIT 2;");
        queries.push_back(TStringBuilder() << "SELECT COUNT(*) FROM $T WHERE " << condition << ";");
    }
    // the limit ends before, inside and right after the keys (NULL, NULL, *) and (1, NULL, *)
    for (const ui32 limit : { 1, 2, 3, 4, 9, 10, 11, 12, 13, 26, 27, 28 }) {
        queries.push_back(TStringBuilder() << "SELECT a, b, c, v FROM $T ORDER BY a, b, c LIMIT " << limit << ";");
        queries.push_back(TStringBuilder() << "SELECT a, b, c, v FROM $T ORDER BY a DESC, b DESC, c DESC LIMIT " << limit << ";");
    }
    // the next page after the key (1, NULL, 5), as a client paginates, and after the prefix (1, NULL)
    queries.push_back("SELECT a, b, c, v FROM $T WHERE a > 1 OR (a = 1 AND (b IS NOT NULL OR (b IS NULL AND c > 5))) ORDER BY a, b, c LIMIT 4;");
    queries.push_back("SELECT a, b, c, v FROM $T WHERE a > 1 OR (a = 1 AND b IS NOT NULL) ORDER BY a, b, c LIMIT 4;");
    // a part of the key
    queries.push_back("SELECT a, b FROM $T ORDER BY a, b LIMIT 13;");
    queries.push_back("SELECT DISTINCT a, b FROM $T ORDER BY a, b;");
    queries.push_back("SELECT a, b, COUNT(*) AS n, COUNT(c) AS nc, MIN(c) AS mn, MAX(c) AS mx FROM $T GROUP BY a, b ORDER BY a, b;");
    queries.push_back("SELECT b, c, COUNT(a) AS na, SUM(v) AS sv FROM $T GROUP BY b, c ORDER BY b, c;");
    return queries;
}

}   // namespace NKikimr::NKqp::NNullablePk
