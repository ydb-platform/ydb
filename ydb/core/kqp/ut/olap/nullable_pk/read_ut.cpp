#include "dataset.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/params/params.h>

namespace NKikimr::NKqp::NNullablePk {

using namespace NYdb;

namespace {

// What the planner may do with a query differs between these runs, the answer must not.
const std::vector<TString> PushdownModes = {
    "",
    "PRAGMA Kikimr.OptEnableOlapPushdown = \"false\";\n",
    "PRAGMA Kikimr.OptEnableOlapSortedRead = \"true\";\n",
};

const std::vector<TString> AggregationModes = {
    "",
    "PRAGMA Kikimr.OptEnableOlapPushdownAggregate = \"true\";\n",
    "PRAGMA Kikimr.OptEnableOlapPushdown = \"false\";\n",
};

std::vector<TString> OrderQueries() {
    std::vector<TString> queries = {
        "SELECT a, b, v FROM $T ORDER BY a, b;",
        "SELECT a, b, v FROM $T ORDER BY a DESC, b DESC;",
        // not a key order: sorted above the shards
        "SELECT a, b, v FROM $T ORDER BY a, b DESC;",
        "SELECT a, b, v FROM $T ORDER BY a DESC, b;",
        "SELECT a, b, v FROM $T ORDER BY b, a;",
        "SELECT a, b, v FROM $T ORDER BY b DESC, a DESC;",
        "SELECT a, b, v FROM $T ORDER BY COALESCE(a, 100), b;",
        "SELECT a, b, v FROM $T ORDER BY v DESC LIMIT 4;",
        // only a part of the key or none of it is selected
        "SELECT a FROM $T ORDER BY a;",
        "SELECT a FROM $T ORDER BY a DESC;",
        "SELECT v FROM $T ORDER BY a, b;",
        "SELECT v FROM $T ORDER BY a DESC, b DESC LIMIT 6;",
        "SELECT a, b FROM $T WHERE v > 3 ORDER BY a, b LIMIT 4;",
        "SELECT v FROM $T WHERE v % 2 = 1 ORDER BY a, b LIMIT 3;",
        "SELECT a, b, v FROM $T ORDER BY a, b LIMIT 3 OFFSET 2;",
        "SELECT a, b, v FROM $T ORDER BY a DESC, b DESC LIMIT 4 OFFSET 9;",
        // the next page after a key, as a client paginates
        "SELECT a, b, v FROM $T WHERE a > 0 OR (a = 0 AND b > 0) ORDER BY a, b LIMIT 4;",
        "SELECT a, b, v FROM $T WHERE a IS NOT NULL OR (a IS NULL AND b > 1) ORDER BY a, b LIMIT 4;",
    };
    // the limit ends inside the NULL keys, right after them and far behind
    for (ui32 limit = 1; limit <= 16; ++limit) {
        queries.push_back(TStringBuilder() << "SELECT a, b, v FROM $T ORDER BY a, b LIMIT " << limit << ";");
        queries.push_back(TStringBuilder() << "SELECT a, b, v FROM $T ORDER BY a DESC, b DESC LIMIT " << limit << ";");
    }
    for (ui32 limit : { 1, 4, 5, 15 }) {
        queries.push_back(TStringBuilder() << "SELECT a FROM $T ORDER BY a LIMIT " << limit << ";");
        queries.push_back(TStringBuilder() << "SELECT a FROM $T ORDER BY a DESC LIMIT " << limit << ";");
    }
    return queries;
}

const std::vector<TString> AggregateQueries = {
    "SELECT COUNT(*), COUNT(a), COUNT(b), MIN(a), MAX(a), MIN(b), MAX(b), SUM(v) FROM $T;",
    "SELECT a, COUNT(*) AS c, COUNT(b) AS cb, MIN(b) AS mn, MAX(b) AS mx, SUM(v) AS sv FROM $T GROUP BY a ORDER BY a;",
    "SELECT b, COUNT(*) AS c, COUNT(a) AS ca, MIN(a) AS mn, MAX(a) AS mx, SUM(v) AS sv FROM $T GROUP BY b ORDER BY b;",
    "SELECT a, b, COUNT(*) AS c FROM $T GROUP BY a, b ORDER BY a, b;",
    "SELECT a, COUNT(*) AS c FROM $T WHERE b IS NULL GROUP BY a ORDER BY a;",
    "SELECT a, COUNT(*) AS c FROM $T GROUP BY a HAVING COUNT(*) > 2 ORDER BY a;",
    "SELECT COUNT(DISTINCT a), COUNT(DISTINCT b) FROM $T;",
    "SELECT COUNT(*) FROM $T WHERE a IS NULL;",
    "SELECT COUNT(*) FROM $T WHERE a IS NOT NULL;",
    // only NULL keys: nothing to take a minimum of
    "SELECT MIN(a), MAX(a), COUNT(a), COUNT(*), SUM(v), AVG(v) FROM $T WHERE a IS NULL;",
    "SELECT MIN(b), MAX(b), COUNT(b), COUNT(*) FROM $T WHERE b IS NULL;",
    "SELECT DISTINCT a FROM $T ORDER BY a;",
    "SELECT DISTINCT b FROM $T ORDER BY b DESC;",
    "SELECT DISTINCT a, b FROM $T ORDER BY a, b;",
    "SELECT COUNT(*) FROM (SELECT DISTINCT a FROM $T);",
};

void CheckFilters(const TString& reader) {
    TTwinTables test(TOptions{ .Reader = reader });
    const TTwins twins = CreateKeyValue(test, { 1, 4 });
    FillKeyValue(test, twins);
    for (const TString& mode : PushdownModes) {
        test.CheckSame(twins, KeyValueFilterQueries(), mode, "separate portions");
    }
    // the same answers once the portions are merged and once their metadata is loaded again
    test.Compact(twins);
    test.CheckSame(twins, KeyValueFilterQueries(), "", "after compaction");
    test.Reboot(twins);
    test.CheckSame(twins, KeyValueFilterQueries(), "", "after restart");
}

// A key of three columns: a NULL cell in the middle of a key, of a key prefix and of a range bound.
void CheckThreeColumnKey(const TString& reader) {
    TTwinTables test(TOptions{ .Reader = reader });
    const TTwins twins = CreateThreeColumnKey(test, { 1, 4 });
    FillThreeColumnKey(test, twins);
    for (const TString& mode : PushdownModes) {
        // the answers themselves: v is the place of the row in key order, (1, NULL, NULL) is the tenth
        test.Expect(twins, "SELECT v FROM $T WHERE a = 1 AND b IS NULL ORDER BY a, b, c;", "[[[10]];[[11]];[[12]]]", mode);
        test.Expect(twins, "SELECT v FROM $T WHERE a = 1 AND b IS NULL AND c IS NULL;", "[[[10]]]", mode);
        test.Expect(twins, "SELECT v FROM $T WHERE a = 1 AND b IS NULL AND c = 5;", "[[[11]]]", mode);
        test.Expect(twins, "SELECT v FROM $T WHERE a = 1 AND b IS NULL AND c > 5;", "[[[12]]]", mode);
        test.Expect(twins, "SELECT v FROM $T WHERE a = 1 AND b = 0 AND c IS NULL;", "[[[13]]]", mode);
        test.Expect(twins, "SELECT v FROM $T WHERE a IS NULL AND b IS NULL AND c IS NULL;", "[[[1]]]", mode);
        test.Expect(twins, "SELECT v FROM $T WHERE b IS NULL AND c IS NULL ORDER BY a, b, c;", "[[[1]];[[10]];[[19]]]", mode);
        test.Expect(twins, "SELECT v FROM $T ORDER BY a, b, c LIMIT 4;", "[[[1]];[[2]];[[3]];[[4]]]", mode);
        test.Expect(twins, "SELECT v FROM $T ORDER BY a DESC, b DESC, c DESC LIMIT 3;", "[[[27]];[[26]];[[25]]]", mode);
        test.Expect(twins, "SELECT v FROM $T WHERE a > 1 OR (a = 1 AND (b IS NOT NULL OR (b IS NULL AND c > 5))) ORDER BY a, b, c LIMIT 3;",
            "[[[12]];[[13]];[[14]]]", mode);
        test.CheckSame(twins, ThreeColumnKeyQueries(), mode, "separate portions");
    }
    test.Compact(twins);
    test.CheckSame(twins, ThreeColumnKeyQueries(), "", "after compaction");
    test.Reboot(twins);
    test.CheckSame(twins, ThreeColumnKeyQueries(), "", "after restart");
}

void CheckOrder(const TString& reader) {
    TTwinTables test(TOptions{ .Reader = reader });
    const TTwins twins = CreateKeyValue(test, { 1, 4 });
    FillKeyValue(test, twins);
    for (const TString& mode : PushdownModes) {
        test.CheckSame(twins, OrderQueries(), mode, "separate portions");
    }
    test.Compact(twins);
    for (const TString& mode : PushdownModes) {
        test.CheckSame(twins, OrderQueries(), mode, "after compaction");
    }
    test.Reboot(twins);
    test.CheckSame(twins, OrderQueries(), PushdownModes.back(), "after restart");
}

void CheckAggregates(const TString& reader) {
    TTwinTables test(TOptions{ .Reader = reader });
    const TTwins twins = CreateKeyValue(test, { 1, 4 });
    FillKeyValue(test, twins);
    for (const TString& mode : AggregationModes) {
        test.CheckSame(twins, AggregateQueries, mode, "separate portions");
    }
    test.Compact(twins);
    for (const TString& mode : AggregationModes) {
        test.CheckSame(twins, AggregateQueries, mode, "after compaction");
    }
}

}   // namespace

Y_UNIT_TEST_SUITE(KqpOlapNullablePkRead) {
    // The answers themselves, not only their equality with the row table: a mistake both kinds of table share would
    // pass the comparison.
    Y_UNIT_TEST(KnownAnswers) {
        TTwinTables test;
        const TTwins twins = CreateKeyValue(test, { 1, 4 });
        FillKeyValue(test, twins);
        for (const TString& mode : PushdownModes) {
            test.Expect(twins, "SELECT v FROM $T WHERE a IS NULL ORDER BY a, b;", "[[[1]];[[2]];[[3]];[[4]]]", mode);
            test.Expect(twins, "SELECT v FROM $T WHERE a IS NOT NULL AND b IS NULL ORDER BY a, b;", "[[[14]];[[5]];[[8]];[[11]]]", mode);
            test.Expect(twins, "SELECT v FROM $T WHERE a = 1 AND b IS NULL;", "[[[8]]]", mode);
            test.Expect(twins, "SELECT v FROM $T WHERE a IS NULL AND b IS NULL;", "[[[1]]]", mode);
            // NULL is not less than 1
            test.Expect(twins, "SELECT v FROM $T WHERE a < 1 ORDER BY a, b;", "[[[14]];[[15]];[[5]];[[6]];[[7]]]", mode);
            test.Expect(twins, "SELECT v FROM $T WHERE a = NULL;", "[]", mode);
            test.Expect(twins, "SELECT v FROM $T WHERE a IN (NULL, 1) ORDER BY a, b;", "[[[8]];[[9]];[[10]]]", mode);
            test.Expect(twins, "SELECT v FROM $T WHERE a NOT IN (NULL, 1);", "[]", mode);
            test.Expect(twins, "SELECT v FROM $T WHERE a IS NULL OR (a = 1 AND b IS NULL) OR (a IS NULL AND b = 5) ORDER BY a, b;",
                "[[[1]];[[2]];[[3]];[[4]];[[8]]]", mode);
            // (1, NULL) > (1, 0) is unknown, (2, NULL) > (1, 0) is true: the first cell decides
            test.Expect(twins, "SELECT v FROM $T WHERE (a, b) > (1, 0) ORDER BY a, b;", "[[[9]];[[10]];[[11]];[[12]];[[13]]]", mode);
            // NULL keys go first in ascending order and last in descending order
            test.Expect(twins, "SELECT v FROM $T ORDER BY a, b LIMIT 5;", "[[[1]];[[2]];[[3]];[[4]];[[14]]]", mode);
            test.Expect(twins, "SELECT v FROM $T ORDER BY a DESC, b DESC LIMIT 3;", "[[[13]];[[12]];[[11]]]", mode);
            test.Expect(twins, "SELECT v FROM $T ORDER BY a DESC, b DESC LIMIT 4 OFFSET 11;", "[[[4]];[[3]];[[2]];[[1]]]", mode);
        }
        for (const TString& mode : AggregationModes) {
            test.Expect(twins, "SELECT COUNT(*), COUNT(a), COUNT(b), MIN(a), MAX(a) FROM $T;", "[[15u;11u;10u;[-1];[5]]]", mode);
            test.Expect(twins, "SELECT MIN(a), MAX(a), COUNT(a), COUNT(*) FROM $T WHERE a IS NULL;", "[[#;#;0u;4u]]", mode);
            test.Expect(twins, "SELECT a, COUNT(*) AS c FROM $T GROUP BY a ORDER BY a;",
                "[[#;4u];[[-1];2u];[[0];3u];[[1];3u];[[2];2u];[[5];1u]]", mode);
            test.Expect(twins, "SELECT COUNT(DISTINCT a), COUNT(DISTINCT b) FROM $T;", "[[5u;3u]]", mode);
        }
    }

    Y_UNIT_TEST_FOR_READERS(Filters, CheckFilters)
    Y_UNIT_TEST_FOR_READERS(ThreeColumnKey, CheckThreeColumnKey)
    Y_UNIT_TEST_FOR_READERS(Order, CheckOrder)
    Y_UNIT_TEST_FOR_READERS(Aggregates, CheckAggregates)

    // The interval tree and the plain scan over portion metadata must select the same portions for ranges whose
    // bounds have NULL cells.
    Y_UNIT_TEST_TWIN(PortionSelection, IntervalTree) {
        TTwinTables test(TOptions{ .IntervalTreeForMetadataSelect = IntervalTree });
        const TTwins twins = CreateKeyValue(test, { 1, 4 });
        FillKeyValue(test, twins);
        test.CheckSame(twins, KeyValueFilterQueries(), "", "separate portions");
        test.Compact(twins);
        test.CheckSame(twins, KeyValueFilterQueries(), "", "after compaction");
        test.Reboot(twins);
        test.CheckSame(twins, KeyValueFilterQueries(), "", "after restart");
    }

    Y_UNIT_TEST(Parameters) {
        TTwinTables test;
        const TTwins twins = CreateKeyValue(test, { 1, 4 });
        FillKeyValue(test, twins);

        const auto check = [&](const TString& declare, const TString& condition, const TParams& params) {
            const std::vector<TString> queries = {
                TStringBuilder() << declare << "\nSELECT a, b, v FROM $T WHERE " << condition << " ORDER BY a, b;",
                TStringBuilder() << declare << "\nSELECT a, b, v FROM $T WHERE " << condition << " ORDER BY a DESC, b DESC LIMIT 2;",
            };
            for (const TString& mode : PushdownModes) {
                test.CheckSame(twins, queries, mode, condition, &params);
            }
        };
        const auto optional = [](const std::optional<i64> value) {
            return TParamsBuilder().AddParam("$p").OptionalInt64(value).Build().Build();
        };
        for (const std::optional<i64> value : { std::optional<i64>(), std::optional<i64>(1), std::optional<i64>(100) }) {
            const TParams params = optional(value);
            for (const TString condition : { "a = $p", "a > $p", "a <= $p", "a != $p", "a IS NOT DISTINCT FROM $p", "a = 1 AND b = $p",
                     "a IS NULL AND b = $p", "a IS NULL AND b >= $p", "COALESCE(a, $p) = 1" }) {
                check("DECLARE $p AS Int64?;", condition, params);
            }
        }
        {
            TParamsBuilder builder;
            builder.AddParam("$list")
                .BeginList()
                .AddListItem().OptionalInt64(std::nullopt)
                .AddListItem().OptionalInt64(1)
                .AddListItem().OptionalInt64(5)
                .EndList()
                .Build();
            const TParams params = builder.Build();
            check("DECLARE $list AS List<Int64?>;", "a IN $list", params);
            check("DECLARE $list AS List<Int64?>;", "a NOT IN $list", params);
            check("DECLARE $list AS List<Int64?>;", "a IS NULL AND b IN $list", params);
        }
        // the key to resume a sorted read from, with a NULL cell at either place
        for (const auto& [first, second] : std::vector<std::pair<std::optional<i64>, std::optional<i64>>>{
                 { std::nullopt, 1 }, { 1, std::nullopt }, { std::nullopt, std::nullopt }, { 0, 0 } }) {
            TParamsBuilder builder;
            builder.AddParam("$key").BeginTuple().AddElement().OptionalInt64(first).AddElement().OptionalInt64(second).EndTuple().Build();
            const TParams params = builder.Build();
            check("DECLARE $key AS Tuple<Int64?, Int64?>;", "(a, b) > $key", params);
            check("DECLARE $key AS Tuple<Int64?, Int64?>;", "(a, b) = $key", params);
            // what a client that pages by key has to send to get the rows after a key with NULL cells
            check("DECLARE $key AS Tuple<Int64?, Int64?>;",
                "(a IS NOT NULL AND $key.0 IS NULL) OR a > $key.0 OR "
                "((a = $key.0 OR (a IS NULL AND $key.0 IS NULL)) AND ((b IS NOT NULL AND $key.1 IS NULL) OR b > $key.1))",
                params);
        }
    }

    // NULL keys never match in a join, whichever side and whichever kind of table they come from.
    Y_UNIT_TEST(Joins) {
        TTwinTables test;
        const TTwins twins = CreateKeyValue(test, { 1, 4 });
        FillKeyValue(test, twins);
        const TTwins other = test.Create("other", "a Int64, b Int64, w Int32, PRIMARY KEY (a, b)", "a", { 1 });
        test.Write(other, "UPSERT INTO $T (a, b, w) VALUES (NULL, NULL, 100), (NULL, 1, 101), (1, NULL, 102), (1, 1, 103), (0, 0, 104), (9, 9, 105);");

        const auto joined = [&](const TString& right) {
            std::vector<TString> queries;
            for (const TString kind : { "INNER", "LEFT", "RIGHT", "FULL" }) {
                queries.push_back(TStringBuilder() << "SELECT l.a AS la, l.b AS lb, l.v AS v, r.a AS ra, r.b AS rb, r.w AS w FROM $T AS l "
                                                   << kind << " JOIN `" << right << "` AS r ON l.a = r.a AND l.b = r.b "
                                                   << "ORDER BY la, lb, ra, rb, v, w;");
                queries.push_back(TStringBuilder() << "SELECT l.a AS la, l.b AS lb, l.v AS v, r.b AS rb, r.w AS w FROM $T AS l " << kind
                                                   << " JOIN `" << right << "` AS r ON l.a = r.a ORDER BY la, lb, rb, v, w;");
            }
            for (const TString kind : { "LEFT SEMI", "LEFT ONLY" }) {
                queries.push_back(TStringBuilder() << "SELECT l.a AS la, l.b AS lb, l.v AS v FROM $T AS l " << kind << " JOIN `" << right
                                                   << "` AS r ON l.a = r.a AND l.b = r.b ORDER BY la, lb;");
                queries.push_back(TStringBuilder() << "SELECT l.a AS la, l.b AS lb, l.v AS v FROM $T AS l " << kind << " JOIN `" << right
                                                   << "` AS r ON l.b = r.b ORDER BY la, lb;");
            }
            return queries;
        };
        // The oracle is the join of the two row tables. First a column table on the left, then also on the right.
        test.CheckSame(twins, joined(other.Row), "", "row table on the right");
        const std::vector<TString> withRow = joined(other.Row);
        const std::vector<TString> withColumn = joined(other.Column.front());
        for (size_t i = 0; i < withRow.size(); ++i) {
            const TString expected = test.Select(TTwinTables::For(withRow[i], twins.Row));
            for (const TString& path : twins.All()) {
                CompareYson(expected, test.Select(TTwinTables::For(withColumn[i], path)), TStringBuilder() << path << ": " << withColumn[i]);
            }
        }
        // the answer itself: two keys without NULL cells are on both sides
        test.Expect(twins, TStringBuilder() << "SELECT l.v AS v, r.w AS w FROM $T AS l INNER JOIN `" << other.Column.front()
                                            << "` AS r ON l.a = r.a AND l.b = r.b ORDER BY v;",
            "[[[6];[104]];[[9];[103]]]");
    }
}

}   // namespace NKikimr::NKqp::NNullablePk
